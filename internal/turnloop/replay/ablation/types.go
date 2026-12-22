// Package ablation executes deterministic, zero-SQLite, zero-LLM offline
// paired replay and ablation experiments across the 3-pillar Nectere adaptive
// reasoning architecture:
//   - Ablation A: Depth vs Width (1-pass, 2-parallel, 2-sequential Propose->Challenge, 10-distinct offline explore)
//   - Ablation B: Per-Specialist Starter Memoria (cold, global, recent-local, count-starter, trained-starter + swapped/stale/tampered negative controls)
//   - Ablation C: Rework v2 & Evidence Critic (checklist vs critic vs effort separation, conditional 2-of-3 panel vs always-3, 5,000-resample root-clustered paired bootstrap)
//   - Ablation D: Zero-interference, authority boundary, redaction audit, and idempotent outbox/index invariants.
package ablation

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/training"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// Config parameterizes deterministic offline ablation execution.
type Config struct {
	Resamples int    `json:"resamples"`
	Seed      uint64 `json:"seed"`

	// Optional model overrides for counterfactual/perturbation evaluation in tests.
	// Excluded from JSON output; nil defaults to production embedded models.
	ReworkModel *rework.ModelV2    `json:"-"`
	CriticModel *critic.PanelModel `json:"-"`
}

// DefaultConfig returns the preregistered 5,000-resample deterministic seed configuration.
func DefaultConfig() Config {
	return Config{
		Resamples: training.DefaultBootstrapResamples,
		Seed:      training.DefaultBootstrapSeed,
	}
}

func (c Config) normalized() Config {
	def := DefaultConfig()
	if c.Resamples <= 0 {
		c.Resamples = def.Resamples
	}
	if c.Seed == 0 {
		c.Seed = def.Seed
	}
	return c
}

// PinnedDigests captures the cryptographic Fari and artifact SHA-256 pins verified
// by this offline ablation run.
type PinnedDigests struct {
	ContractDeliberationFariSHA256 string `json:"contract_deliberation_fari_sha256"`
	StarterMemoriaFariSHA256       string `json:"starter_memoria_fari_sha256"`
	StarterEmbeddedBundleSHA256    string `json:"starter_embedded_bundle_sha256"`
	ReworkV2FariSHA256             string `json:"rework_v2_fari_sha256"`
	ReworkV2WeightsSHA256          string `json:"rework_v2_weights_sha256"`
	CriticFariSHA256               string `json:"critic_fari_sha256"`
	CriticWeightsSHA256            string `json:"critic_weights_sha256"`
	TrainingFariSHA256             string `json:"training_fari_sha256"`
}

// CollectPinnedDigests returns the compiled Fari and embedded artifact SHA-256 pins.
func CollectPinnedDigests() PinnedDigests {
	return PinnedDigests{
		ContractDeliberationFariSHA256: contract.DeliberationPolicySourceSHA256(),
		StarterMemoriaFariSHA256:       (startermemoria.EvalStarterAdvisoryGateResult{}).SourceSHA256(),
		StarterEmbeddedBundleSHA256:    startermemoria.EmbeddedBundleSHA256,
		ReworkV2FariSHA256:             rework.PolicySHA256V2(),
		ReworkV2WeightsSHA256:          rework.EmbeddedWeightsV2SHA256,
		CriticFariSHA256:               critic.PolicySHA256(),
		CriticWeightsSHA256:            critic.Version(),
		TrainingFariSHA256:             training.PolicySourceSHA256(),
	}
}

// LatencySummary summarizes observed wall-clock durations in milliseconds.
type LatencySummary struct {
	Samples int     `json:"samples"`
	P50Ms   float64 `json:"p50_ms"`
	P95Ms   float64 `json:"p95_ms"`
	MaxMs   float64 `json:"max_ms"`
}

func summarizeLatencies(samples []time.Duration) LatencySummary {
	if len(samples) == 0 {
		return LatencySummary{}
	}
	ms := make([]float64, len(samples))
	for i, d := range samples {
		ms[i] = float64(d) / float64(time.Millisecond)
	}
	slices.Sort(ms)
	p50Idx := (len(ms) * 50) / 100
	if p50Idx >= len(ms) {
		p50Idx = len(ms) - 1
	}
	p95Idx := int(math.Ceil(float64(len(ms))*0.95)) - 1
	if p95Idx < 0 {
		p95Idx = 0
	}
	if p95Idx >= len(ms) {
		p95Idx = len(ms) - 1
	}
	return LatencySummary{
		Samples: len(ms),
		P50Ms:   ms[p50Idx],
		P95Ms:   ms[p95Idx],
		MaxMs:   ms[len(ms)-1],
	}
}

func truncateHex(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// DepthArmMetrics summarizes one deliberation depth/width arm in Ablation A.
type DepthArmMetrics struct {
	Arm                    string         `json:"arm"`
	Turns                  int            `json:"turns"`
	TotalPasses            int            `json:"total_passes"`
	MaxDepthObserved       int            `json:"max_depth_observed"`
	ProbeCalls             int            `json:"probe_calls"`
	HealthyTurnProbes      int            `json:"healthy_turn_probes"`
	EmptyReleaseProbes     int            `json:"empty_release_probes"`
	ZeroClaimWastes        int            `json:"zero_claim_wastes"`
	ZeroClaimResolved      int            `json:"zero_claim_resolved"`
	MaskedBlockersResolved int            `json:"masked_blockers_resolved"`
	RepeatedHashHalts      int            `json:"repeated_hash_halts"`
	ExtraProviderCalls     int            `json:"extra_provider_calls"`
	HasUnknownPreserved    bool           `json:"has_unknown_preserved"`
	PinProtectedPreserved  bool           `json:"pin_protected_preserved"`
	Latency                LatencySummary `json:"latency"`
	Passed                 bool           `json:"passed"`
	Notes                  string         `json:"notes,omitempty"`
}

// DepthVsWidthReport holds all 4 arms of Ablation A.
type DepthVsWidthReport struct {
	Arms   []DepthArmMetrics `json:"arms"`
	Passed bool              `json:"passed"`
}

// StarterArmMetrics summarizes one Starter Memoria baseline/treatment arm in Ablation B.
type StarterArmMetrics struct {
	Arm                         string  `json:"arm"`
	CohortTasks                 int     `json:"cohort_tasks"`
	ColdStartLogLoss            float64 `json:"cold_start_log_loss"`
	ColdStartBrier              float64 `json:"cold_start_brier"`
	ColdStartDurationAccuracy   float64 `json:"cold_start_duration_accuracy"`
	MidCohortN6LogLoss          float64 `json:"mid_cohort_n6_log_loss"`
	ShiftedN48LogLoss           float64 `json:"shifted_n48_log_loss"`
	ShiftedN48MeanShiftGuard    float64 `json:"shifted_n48_mean_shift_guard"`
	ShiftedN48TakeoverDecay     float64 `json:"shifted_n48_takeover_decay"`
	LocalEvidenceAt23Point999   int     `json:"local_evidence_at_23_999"`
	Evidence24UnlockedPremature bool    `json:"evidence24_unlocked_premature"`
	Passed                      bool    `json:"passed"`
	Notes                       string  `json:"notes,omitempty"`
}

// StarterNegativeControlResult records one fail-closed negative control verification.
type StarterNegativeControlResult struct {
	Name                 string                       `json:"name"`
	AbstainReason        startermemoria.AbstainReason `json:"abstain_reason"`
	UsedStarter          bool                         `json:"used_starter"`
	Abstained            bool                         `json:"abstained"`
	EffectivePriorWeight float64                      `json:"effective_prior_weight"`
	LocalFallbackIntact  bool                         `json:"local_fallback_intact"`
	Passed               bool                         `json:"passed"`
}

// StarterMemoriaReport holds Ablation B comparison metrics, 5,000-resample bootstraps,
// and fail-closed negative controls.
type StarterMemoriaReport struct {
	Arms                    []StarterArmMetrics            `json:"arms"`
	TrainedVsColdLogLoss    training.PairedBootstrapResult `json:"trained_vs_cold_log_loss"`
	TrainedVsGlobalLogLoss  training.PairedBootstrapResult `json:"trained_vs_global_log_loss"`
	TrainedVsRecentColdLoss training.PairedBootstrapResult `json:"trained_vs_recent_cold_log_loss"`
	TrainedVsCountColdLoss  training.PairedBootstrapResult `json:"trained_vs_count_cold_log_loss"`
	NegativeControls        []StarterNegativeControlResult `json:"negative_controls"`
	Passed                  bool                           `json:"passed"`
}

// ReworkV2SeparationReport verifies Rework Predictor v2 checklist vs effort routing,
// CanRaiseEffort gating, ReadOnly suppression, fail-closed StarterPrior isolation,
// and paired root-clustered calibration on its own evaluated replay predictions.
type ReworkV2SeparationReport struct {
	ModelVersion                   string                         `json:"model_version"`
	CohortStats                    training.DatasetStats          `json:"cohort_stats"`
	BaseRate                       float64                        `json:"base_rate"`
	ControlMetrics                 training.ScalarMetrics         `json:"control_metrics"`
	CandidateMetrics               training.ScalarMetrics         `json:"candidate_metrics"`
	TotalBoundaryCases             int                            `json:"total_boundary_cases"`
	NormalCount                    int                            `json:"normal_count"`
	ChecklistCount                 int                            `json:"checklist_count"`
	ChecklistAndEffortCount        int                            `json:"checklist_and_effort_count"`
	CohortNormalCount              int                            `json:"cohort_normal_count"`
	CohortChecklistCount           int                            `json:"cohort_checklist_count"`
	CohortChecklistAndEffortCount  int                            `json:"cohort_checklist_and_effort_count"`
	ChecklistWithoutEffortGated    int                            `json:"checklist_without_effort_gated"`
	MediumRiskSeparatedToChecklist bool                           `json:"medium_risk_separated_to_checklist"`
	CanRaiseEffortFalseCapped      bool                           `json:"can_raise_effort_false_capped"`
	ReadOnlySuppressedToNormal     bool                           `json:"read_only_suppressed_to_normal"`
	InvalidStarterPriorIsolated    bool                           `json:"invalid_starter_prior_isolated"`
	BootstrapLogLoss               training.PairedBootstrapResult `json:"bootstrap_log_loss"`
	BootstrapBrier                 training.PairedBootstrapResult `json:"bootstrap_brier"`
	BootstrapECE                   training.PairedBootstrapResult `json:"bootstrap_ece"`
	BootstrapAccuracy              training.PairedBootstrapResult `json:"bootstrap_accuracy"`
	Passed                         bool                           `json:"passed"`
}

// CriticPanelMetrics summarizes Ablation C Evidence Critic comparisons across
// checklist-only, learned-only, conditional 2-of-3 panel, and always-3 control,
// bootstrapped directly over the panel's evaluated replay predictions.
type CriticPanelMetrics struct {
	ModelVersion                 string                         `json:"model_version"`
	CohortStats                  training.DatasetStats          `json:"cohort_stats"`
	BaseRate                     float64                        `json:"base_rate"`
	SubmissionsEvaluated         int                            `json:"submissions_evaluated"`
	ChecklistMetrics             training.ScalarMetrics         `json:"checklist_metrics"`
	LearnedMetrics               training.ScalarMetrics         `json:"learned_metrics"`
	ConditionalPanelMetrics      training.ScalarMetrics         `json:"conditional_panel_metrics"`
	Always3ControlMetrics        training.ScalarMetrics         `json:"always3_control_metrics"`
	ChecklistAccuracy            float64                        `json:"checklist_accuracy"`
	LearnedAccuracy              float64                        `json:"learned_accuracy"`
	ConditionalPanelAccuracy     float64                        `json:"conditional_panel_accuracy"`
	Always3ControlAccuracy       float64                        `json:"always3_control_accuracy"`
	ConditionalTotalReaderCalls  int                            `json:"conditional_total_reader_calls"`
	Always3TotalReaderCalls      int                            `json:"always3_total_reader_calls"`
	ThirdReaderInvokedCount      int                            `json:"third_reader_invoked_count"`
	ThirdReaderCallsSaved        int                            `json:"third_reader_calls_saved"`
	AuthorityAllFalse            bool                           `json:"authority_all_false"`
	HeldOutAbstainedZeroCalls    bool                           `json:"held_out_abstained_zero_calls"`
	SingleReceiptAtomicityChecks bool                           `json:"single_receipt_atomicity_checks"`
	BootstrapLogLoss             training.PairedBootstrapResult `json:"bootstrap_log_loss"`
	BootstrapBrier               training.PairedBootstrapResult `json:"bootstrap_brier"`
	BootstrapAccuracy            training.PairedBootstrapResult `json:"bootstrap_accuracy"`
	PanelVsChecklistLogLoss      training.PairedBootstrapResult `json:"panel_vs_checklist_log_loss"`
	PanelVsChecklistBrier        training.PairedBootstrapResult `json:"panel_vs_checklist_brier"`
	PanelVsChecklistAccuracy     training.PairedBootstrapResult `json:"panel_vs_checklist_accuracy"`
	Passed                       bool                           `json:"passed"`
}

// TrainerOOFReference records out-of-fold reference metrics emitted by the clean
// exposure-graded trainer CLI (internal/cogitamus/training). Kept strictly separate
// from runtime replay evaluations on ReworkV2 and Critic.
type TrainerOOFReference struct {
	ArtifactSHA256     string                         `json:"artifact_sha256"`
	BootstrapResamples int                            `json:"bootstrap_resamples"`
	ReworkStats        training.DatasetStats          `json:"rework_stats"`
	ReworkLogLoss      training.PairedBootstrapResult `json:"rework_log_loss"`
	ReworkBrier        training.PairedBootstrapResult `json:"rework_brier"`
	ReworkECE          training.PairedBootstrapResult `json:"rework_ece"`
	CriticStats        training.DatasetStats          `json:"critic_stats"`
	CriticLogLoss      training.PairedBootstrapResult `json:"critic_log_loss"`
	CriticBrier        training.PairedBootstrapResult `json:"critic_brier"`
	CriticAccuracy     training.PairedBootstrapResult `json:"critic_accuracy"`
}

// TargetedCogitosReport holds Ablation C evaluated policy replay results alongside
// separated trainer OOF reference metrics.
type TargetedCogitosReport struct {
	ArtifactSHA256   string                   `json:"artifact_sha256"`
	ReworkV2         ReworkV2SeparationReport `json:"rework_v2"`
	Critic           CriticPanelMetrics       `json:"critic"`
	TrainerReference TrainerOOFReference      `json:"trainer_reference"`
	Passed           bool                     `json:"passed"`
}

// InvariantCheckResult records one invariant verification in Ablation D.
type InvariantCheckResult struct {
	Name    string `json:"name"`
	Details string `json:"details"`
	Passed  bool   `json:"passed"`
}

// InvariantAuditReport holds Ablation D audit results.
type InvariantAuditReport struct {
	Checks []InvariantCheckResult `json:"checks"`
	Passed bool                   `json:"passed"`
}

// Report is the complete machine- and human-readable report from all 4 offline ablations.
type Report struct {
	GeneratedAtUTC  time.Time             `json:"generated_at_utc"`
	Config          Config                `json:"config"`
	Digests         PinnedDigests         `json:"digests"`
	DepthVsWidth    DepthVsWidthReport    `json:"depth_vs_width"`
	StarterMemoria  StarterMemoriaReport  `json:"starter_memoria"`
	TargetedCogitos TargetedCogitosReport `json:"targeted_cogitos"`
	Invariants      InvariantAuditReport  `json:"invariants"`
	AllPassed       bool                  `json:"all_passed"`
}

// RenderMarkdown formats r into concise markdown summary tables suitable for CLI
// inspection, CI logs, and operator documentation.
func (r Report) RenderMarkdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Adaptive Reasoning, Starter Memoria & Targeted Cogitos — Offline Paired Ablation Report\n\n")
	fmt.Fprintf(&b, "- **AllPassed:** `%t` | **Seed:** `%d` | **Bootstrap Resamples:** `%d` | **Extra Provider Calls:** `0`\n\n",
		r.AllPassed, r.Config.Seed, r.Config.Resamples)

	b.WriteString("## Ablation A: Depth vs Width (`internal/turnloop/collective`)\n\n")
	b.WriteString("| Arm | Turns | Passes | Probes (Healthy / EmptyRel) | Zero-Claim Resolved / Wasted | Masked Blockers Resolved | Hash Halts | p50 / p95 (ms) | Status |\n")
	b.WriteString("|---|---:|---:|---|---:|---:|---:|---:|:---:|\n")
	for _, a := range r.DepthVsWidth.Arms {
		status := "FAIL"
		if a.Passed {
			status = "PASS"
		}
		fmt.Fprintf(&b, "| `%s` | %d | %d | %d (%d / %d) | %d / %d | %d | %d | %.3f / %.3f | %s |\n",
			a.Arm, a.Turns, a.TotalPasses, a.ProbeCalls, a.HealthyTurnProbes, a.EmptyReleaseProbes,
			a.ZeroClaimResolved, a.ZeroClaimWastes, a.MaskedBlockersResolved, a.RepeatedHashHalts,
			a.Latency.P50Ms, a.Latency.P95Ms, status)
	}

	b.WriteString("\n## Ablation B: Per-Specialist Starter Memoria (`internal/cogitamus/startermemoria` & `experience`)\n\n")
	b.WriteString("| Arm | Cohort Tasks | Cold LogLoss | Cold Brier | Cold Dur Acc | Mid(n=6) LogLoss | Shifted(n=48) LogLoss | ShiftGuard(n=48) | Takeover(n=48) | Status |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|:---:|\n")
	for _, a := range r.StarterMemoria.Arms {
		status := "FAIL"
		if a.Passed {
			status = "PASS"
		}
		fmt.Fprintf(&b, "| `%s` | %d | %.4f | %.4f | %.3f | %.4f | %.4f | %.3f | %.3f | %s |\n",
			a.Arm, a.CohortTasks, a.ColdStartLogLoss, a.ColdStartBrier, a.ColdStartDurationAccuracy,
			a.MidCohortN6LogLoss, a.ShiftedN48LogLoss, a.ShiftedN48MeanShiftGuard, a.ShiftedN48TakeoverDecay, status)
	}
	fmt.Fprintf(&b, "\n- **5,000-Resample Paired Bootstrap (Duration Cold LogLoss):** `trained_starter` vs `cold` delta=`%.4f` (95%% CI `[%.4f, %.4f]`, `p=%.4g`); vs `global` delta=`%.4f` (95%% CI `[%.4f, %.4f]`, `p=%.4g`); vs `recent_local` delta=`%.4f` (`p=%.4g`); vs `count_starter` delta=`%.4f`\n",
		r.StarterMemoria.TrainedVsColdLogLoss.ObservedDelta, r.StarterMemoria.TrainedVsColdLogLoss.CI95Low, r.StarterMemoria.TrainedVsColdLogLoss.CI95High, r.StarterMemoria.TrainedVsColdLogLoss.TwoSidedPValue,
		r.StarterMemoria.TrainedVsGlobalLogLoss.ObservedDelta, r.StarterMemoria.TrainedVsGlobalLogLoss.CI95Low, r.StarterMemoria.TrainedVsGlobalLogLoss.CI95High, r.StarterMemoria.TrainedVsGlobalLogLoss.TwoSidedPValue,
		r.StarterMemoria.TrainedVsRecentColdLoss.ObservedDelta, r.StarterMemoria.TrainedVsRecentColdLoss.TwoSidedPValue,
		r.StarterMemoria.TrainedVsCountColdLoss.ObservedDelta)
	b.WriteString("- **Negative Controls:** ")
	for i, nc := range r.StarterMemoria.NegativeControls {
		if i > 0 {
			b.WriteString("; ")
		}
		fmt.Fprintf(&b, "`%s` (`%s`, used=%t, abstained=%t, w_eff=%.1f, pass=%t)",
			nc.Name, nc.AbstainReason, nc.UsedStarter, nc.Abstained, nc.EffectivePriorWeight, nc.Passed)
	}
	b.WriteString("\n\n## Ablation C: Evaluated Rework v2 & Evidence Critic Paired Replay (`internal/cogitamus/{rework,critic,training}`)\n\n")
	rw := r.TargetedCogitos.ReworkV2
	fmt.Fprintf(&b, "- **Rework v2 Boundary & Effort Gating:** cases=%d (`normal=%d`, `checklist=%d`, `checklist_and_effort=%d`), medium-risk separated=`%t`, `CanRaiseEffort=false` capped=`%t`, `ReadOnly` suppressed=`%t`, invalid starter isolated=`%t`\n",
		rw.TotalBoundaryCases, rw.NormalCount, rw.ChecklistCount, rw.ChecklistAndEffortCount,
		rw.MediumRiskSeparatedToChecklist, rw.CanRaiseEffortFalseCapped, rw.ReadOnlySuppressedToNormal, rw.InvalidStarterPriorIsolated)
	fmt.Fprintf(&b, "- **Rework v2 Evaluated Replay Cohort (%d tasks / %d roots, model=`%s`):** cohort routing (`normal=%d`, `checklist=%d`, `checklist_and_effort=%d`, no-effort gated=%d); Base-Rate LogLoss=`%.4f` -> Candidate LogLoss=`%.4f` (Brier=`%.4f`, ECE=`%.4f`, Acc=`%.3f`)\n",
		rw.CohortStats.GradedTasks, rw.CohortStats.RootClusters, truncateHex(rw.ModelVersion, 12),
		rw.CohortNormalCount, rw.CohortChecklistCount, rw.CohortChecklistAndEffortCount, rw.ChecklistWithoutEffortGated,
		rw.ControlMetrics.LogLoss, rw.CandidateMetrics.LogLoss, rw.CandidateMetrics.Brier, rw.CandidateMetrics.ECE, rw.CandidateMetrics.Accuracy)
	fmt.Fprintf(&b, "- **Rework v2 Replay 5,000-Resample Paired Bootstrap:** LogLoss delta=`%.4f` (`[%.4f, %.4f]`, `p=%.4g`), Brier delta=`%.4f` (`[%.4f, %.4f]`, `p=%.4g`), ECE delta=`%.4f`\n",
		rw.BootstrapLogLoss.ObservedDelta, rw.BootstrapLogLoss.CI95Low, rw.BootstrapLogLoss.CI95High, rw.BootstrapLogLoss.TwoSidedPValue,
		rw.BootstrapBrier.ObservedDelta, rw.BootstrapBrier.CI95Low, rw.BootstrapBrier.CI95High, rw.BootstrapBrier.TwoSidedPValue,
		rw.BootstrapECE.ObservedDelta)
	cr := r.TargetedCogitos.Critic
	fmt.Fprintf(&b, "- **Evidence Critic Evaluated Replay Panel (%d submissions / %d roots, model=`%s`):** Checklist Acc=`%.3f` (LogLoss=`%.4f`), Learned Acc=`%.3f` (LogLoss=`%.4f`), Conditional 2-of-3 Acc=`%.3f` (LogLoss=`%.4f`, Brier=`%.4f`; %d reader calls; 3rd invoked=%d vs always-3=%d -> %d calls saved), Always-3 Acc=`%.3f`, AuthorityAllFalse=`%t`, HeldOutAbstain=`%t`, Atomicity=`%t`\n",
		cr.CohortStats.GradedTasks, cr.CohortStats.RootClusters, truncateHex(cr.ModelVersion, 12),
		cr.ChecklistAccuracy, cr.ChecklistMetrics.LogLoss,
		cr.LearnedAccuracy, cr.LearnedMetrics.LogLoss,
		cr.ConditionalPanelAccuracy, cr.ConditionalPanelMetrics.LogLoss, cr.ConditionalPanelMetrics.Brier,
		cr.ConditionalTotalReaderCalls, cr.ThirdReaderInvokedCount, cr.Always3TotalReaderCalls, cr.ThirdReaderCallsSaved,
		cr.Always3ControlAccuracy,
		cr.AuthorityAllFalse, cr.HeldOutAbstainedZeroCalls, cr.SingleReceiptAtomicityChecks)
	fmt.Fprintf(&b, "- **Evidence Critic Replay 5,000-Resample Paired Bootstrap (vs Base-Rate / vs Checklist-Only):** vs Base-Rate LogLoss delta=`%.4f` (`[%.4f, %.4f]`, `p=%.4g`), Brier delta=`%.4f`, Acc delta=`%.4f`; vs Checklist-Only LogLoss delta=`%.4f` (`[%.4f, %.4f]`, `p=%.4g`), Acc delta=`%.4f`\n",
		cr.BootstrapLogLoss.ObservedDelta, cr.BootstrapLogLoss.CI95Low, cr.BootstrapLogLoss.CI95High, cr.BootstrapLogLoss.TwoSidedPValue,
		cr.BootstrapBrier.ObservedDelta, cr.BootstrapAccuracy.ObservedDelta,
		cr.PanelVsChecklistLogLoss.ObservedDelta, cr.PanelVsChecklistLogLoss.CI95Low, cr.PanelVsChecklistLogLoss.CI95High, cr.PanelVsChecklistLogLoss.TwoSidedPValue,
		cr.PanelVsChecklistAccuracy.ObservedDelta)
	tr := r.TargetedCogitos.TrainerReference
	fmt.Fprintf(&b, "- **Exposure-Graded Trainer OOF Reference (`train-targeted-cogitos`, `%s`):** Rework (%d tasks / %d roots) LogLoss delta=`%.4f`, Brier delta=`%.4f`; Critic (%d submissions / %d roots) LogLoss delta=`%.4f`, Acc delta=`%.4f`\n",
		truncateHex(tr.ArtifactSHA256, 12),
		tr.ReworkStats.GradedTasks, tr.ReworkStats.RootClusters, tr.ReworkLogLoss.ObservedDelta, tr.ReworkBrier.ObservedDelta,
		tr.CriticStats.GradedTasks, tr.CriticStats.RootClusters, tr.CriticLogLoss.ObservedDelta, tr.CriticAccuracy.ObservedDelta)

	b.WriteString("\n## Ablation D: Zero-Interference, Authority & Zero-Duplicate Invariants\n\n")
	for _, chk := range r.Invariants.Checks {
		status := "FAIL"
		if chk.Passed {
			status = "PASS"
		}
		fmt.Fprintf(&b, "- **[%s]** `%s`: %s\n", status, chk.Name, chk.Details)
	}
	return b.String()
}
