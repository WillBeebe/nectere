package replay

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
	"github.com/WillBeebe/nectere/v2/internal/policyopt"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nectere/v2/internal/swarm/placement"
	"github.com/WillBeebe/nectere/v2/internal/swarm/resources"
)

const (
	// ReportSchemaVersion versions the offline replay JSON/Markdown scorecard output.
	ReportSchemaVersion = "phase1-quota-replay/v1"

	// Verdict values for the Phase 1 Go/No-Go Scorecard.
	VerdictGo            = "GO"
	VerdictConditionalGo = "CONDITIONAL_GO"
	VerdictNoGo          = "NO_GO"

	// Gate status values.
	GatePass             = "PASS"
	GateWarn             = "WARN"
	GateFail             = "FAIL"
	GateInsufficientData = "INSUFFICIENT_DATA"

	// Phase 2 E1 Pass/Stop gate verdicts and safety thresholds.
	E1GatePass             = "PASS"
	E1GateStop             = "STOP"
	E1GateInsufficientData = "INSUFFICIENT_DATA"

	// Phase 2 mismatch root-cause classifications.
	MismatchClassHistoricalP2cT1 = "historical_p2c_t1_fixed"
	MismatchClassGenuine         = "genuine_mismatch"

	// Canonical routing entry points matching internal/swarm/route_trace.go.
	RouteEntrySpawn         = "spawn"
	RouteEntryPreparedStart = "prepared_start"
	RouteEntryExplicitClaim = "explicit_claim"
	RouteEntryNextReady     = "next_ready"
	RouteEntryAutoDispatch  = "auto_dispatch"
	RouteEntryRecovery      = "recovery"
	RouteEntryDAGNode       = "dag_node"

	e1MinCanaryOutcomesPerArm = 5
	e1MaxAcceptDropPct        = 5.0
	e1MaxReworkSpikePct       = 5.0
	e1MaxWTUSpikePct          = 10.0

	defaultEstCallsPerTask = 12.0
	maxMismatchSamples     = 25
	sqliteReadBusyMs       = 5000
	sqliteReadCachePages   = -2000
)

var canonicalRouteEntryPoints = []string{
	RouteEntrySpawn,
	RouteEntryPreparedStart,
	RouteEntryExplicitClaim,
	RouteEntryNextReady,
	RouteEntryAutoDispatch,
	RouteEntryRecovery,
	RouteEntryDAGNode,
}

// Config configures a strictly read-only, deterministic offline replay run.
// Pointer-containing fields precede scalar fields for GC efficiency.
type Config struct {
	Cutoff          time.Time
	SwarmDBPaths    []string
	DecisionsDBPath string
	QuotaLedgerPath string
	SwarmsDir       string
	ScopeKey        string
}

// Report is the complete deterministic Phase 1 offline replay output and Phase 2 E0/E1 scorecard.
// Pointer-containing fields precede scalar fields for GC efficiency.
type Report struct {
	Windows       []WindowFunnel           `json:"windows"`
	NativeUsage   []NativeUnitUsageSummary `json:"native_usage"`
	Uncertainty   []DemandUncertaintyBand  `json:"demand_uncertainty_bands"`
	Inputs        InputSummary             `json:"inputs"`
	PolicyOpt     PolicyOptAudit           `json:"policyopt_audit"`
	AAParity      AAParityReport           `json:"aa_parity"`
	E0Matrix      E0ExposureMatrix         `json:"e0_exposure_matrix"`
	E1Readout     E1CohortReadout          `json:"e1_cohort_readout"`
	UnknownMask   UnknownMaskReport        `json:"unknown_mask"`
	Scorecard     Phase1Scorecard          `json:"scorecard"`
	SchemaVersion string                   `json:"schema_version"`
	CutoffUTC     string                   `json:"cutoff_utc"`
	CutoffSource  string                   `json:"cutoff_source"`
	ReportDigest  string                   `json:"report_digest"`
}

// InputSummary records which read-only inputs were loaded and how many future records
// were excluded by the strict cutoff timestamp.
// Pointer-containing fields precede scalar fields for GC efficiency.
type InputSummary struct {
	SwarmDBPaths        []string       `json:"swarm_db_paths,omitempty"`
	ExcludedAfterCutoff map[string]int `json:"excluded_after_cutoff"`
	RowCounts           map[string]int `json:"row_counts"`
	DecisionsDBPath     string         `json:"decisions_db_path,omitempty"`
	QuotaLedgerPath     string         `json:"quota_ledger_path,omitempty"`
	SwarmsDir           string         `json:"swarms_dir,omitempty"`
	SwarmDBsLoaded      int            `json:"swarm_dbs_loaded"`
	DecisionsDBLoaded   bool           `json:"decisions_db_loaded"`
	QuotaLedgerLoaded   bool           `json:"quota_ledger_loaded"`
	ReadOnlyMode        bool           `json:"read_only_mode"`
}

// WindowFunnel summarizes one quota window (from jev_quota_cycle_summaries and/or
// quota_ledger.jsonl classified via placement.ClassifyQuotaWindow) aligned with
// per-window routing, trace, usage, 429, overshoot, experiment, and task funnel counts.
// Pointer-containing fields precede scalar fields for GC efficiency.
type WindowFunnel struct {
	RouteTracesByEntry   map[string]int `json:"route_traces_by_entry,omitempty"`
	WindowKey            string         `json:"window_key"`
	EpochKey             string         `json:"epoch_key,omitempty"`
	ScopeKey             string         `json:"scope_key"`
	BucketID             string         `json:"bucket_id"`
	Family               string         `json:"family,omitempty"`
	Unit                 string         `json:"unit,omitempty"`
	Source               string         `json:"source"`
	EvidenceSource       string         `json:"evidence_source"`
	Confidence           string         `json:"confidence"`
	StartUTC             string         `json:"start_utc,omitempty"`
	EndUTC               string         `json:"end_utc,omitempty"`
	PrevResetAtUTC       string         `json:"prev_reset_at_utc,omitempty"`
	ObservedRolloverUTC  string         `json:"observed_rollover_utc,omitempty"`
	Capacity             float64        `json:"capacity"`
	ExpiredUnusedPct     float64        `json:"expired_unused_pct"`
	ResetToPct           float64        `json:"reset_to_pct"`
	MinutesAtOrBelowSoft float64        `json:"minutes_at_or_below_soft"`
	MinutesFrozen        float64        `json:"minutes_frozen"`
	Peak5mBurnPct        float64        `json:"peak_5m_burn_pct"`
	Peak1hBurnPct        float64        `json:"peak_1h_burn_pct"`
	SampleAgeSec         float64        `json:"sample_age_sec"`
	CoveragePct          float64        `json:"coverage_pct"`
	StartNs              int64          `json:"start_ns"`
	EndNs                int64          `json:"end_ns"`
	SkippedEpochs        int            `json:"skipped_epochs"`
	SampleCount          int            `json:"sample_count"`
	RouteTracesTotal     int            `json:"route_traces_total"`
	RouteTracesComplete  int            `json:"route_traces_complete"`
	RouteTracesProv      int            `json:"route_traces_provisional"`
	ShadowDiffCount      int            `json:"shadow_diff_count"`
	RoutingEventsTotal   int            `json:"routing_events_total"`
	PaceShedCount        int            `json:"pace_shed_count"`
	FlashPrecheckCaught  int            `json:"flash_precheck_caught"`
	OvershootCount       int            `json:"overshoot_count"`
	Event429Count        int            `json:"event_429_count"`
	UsageSegmentsValid   int            `json:"usage_segments_valid"`
	UsageSegmentsInvalid int            `json:"usage_segments_invalid"`
	ExperimentAssigns    int            `json:"experiment_assignments"`
	ExperimentTrials     int            `json:"experiment_trials"`
	TaperTrials          int            `json:"taper_trials"`
	SwarmTasksCreated    int            `json:"swarm_tasks_created"`
	SwarmTasksAccepted   int            `json:"swarm_tasks_accepted"`
	SwarmTasksRejected   int            `json:"swarm_tasks_rejected"`
}

// RoleGroupNativeUsage summarizes native usage for one role group inside a (bucket, unit).
// Pointer-containing fields precede scalar fields for GC efficiency.
type RoleGroupNativeUsage struct {
	RoleGroup    string  `json:"role_group"`
	NativeUnits  float64 `json:"native_units"`
	WTUEst       float64 `json:"wtu_est"`
	InputTokens  uint64  `json:"input_tokens"`
	OutputTokens uint64  `json:"output_tokens"`
	Segments     int     `json:"segments"`
	ModelCalls   int     `json:"model_calls"`
}

// NativeUnitUsageSummary aggregates append-only usage segments and burn-tick residuals
// strictly separated by (BucketID, Unit) — never mixing WTU and calls.
// Pointer-containing fields precede scalar fields for GC efficiency.
type NativeUnitUsageSummary struct {
	InvalidByReason      map[string]int         `json:"invalid_by_reason,omitempty"`
	ByRoleGroup          []RoleGroupNativeUsage `json:"by_role_group,omitempty"`
	BucketID             string                 `json:"bucket_id"`
	Unit                 string                 `json:"unit"`
	TotalWTUEst          float64                `json:"total_wtu_est"`
	MeanCoveragePct      float64                `json:"mean_coverage_pct"`
	MinCoveragePct       float64                `json:"min_coverage_pct"`
	SumKnownLocalDelta   float64                `json:"sum_known_local_delta"`
	SumSignedResidual    float64                `json:"sum_signed_residual"`
	SumAbsResidual       float64                `json:"sum_abs_residual"`
	ObservedNativeDelta  float64                `json:"observed_native_delta"`
	ResidualRatio        float64                `json:"residual_ratio"`
	TotalInputTokens     uint64                 `json:"total_input_tokens"`
	TotalOutputTokens    uint64                 `json:"total_output_tokens"`
	TotalCacheReadTokens uint64                 `json:"total_cache_read_tokens"`
	ValidSegments        int                    `json:"valid_segments"`
	InvalidSegments      int                    `json:"invalid_segments"`
	CrossesResetSegments int                    `json:"crosses_reset_segments"`
	TotalModelCalls      int                    `json:"total_model_calls"`
	TickCount            int                    `json:"tick_count"`
	ValidTicks           int                    `json:"valid_ticks"`
	InvalidTicks         int                    `json:"invalid_ticks"`
}

// PolicyOptAudit verifies Phase 1B task-vs-switch separation, direction labeling,
// zero cost duplication, missing-savings guarding, and the 21-parameter consumer audit.
// Pointer-containing fields precede scalar fields for GC efficiency.
type PolicyOptAudit struct {
	DirectionCounts         map[string]int `json:"direction_counts"`
	SwitchKindCounts        map[string]int `json:"switch_kind_counts"`
	ParamScopeCounts        map[string]int `json:"param_scope_counts"`
	ParamAuditError         string         `json:"param_audit_error,omitempty"`
	RawValidTrialCostUSD    float64        `json:"raw_valid_trial_cost_usd"`
	ReplayedTaskCostUSD     float64        `json:"replayed_task_cost_usd"`
	CostDeltaUSD            float64        `json:"cost_delta_usd"`
	TotalTaperTrials        int            `json:"total_taper_trials"`
	PendingTaperTrials      int            `json:"pending_taper_trials"`
	IncompleteTaperTrials   int            `json:"incomplete_taper_trials"`
	CutoffMaskedTrials      int            `json:"cutoff_masked_trials"`
	EligibleCompletedTrials int            `json:"eligible_completed_trials"`
	DefaultProfileSkipped   int            `json:"default_profile_skipped"`
	TaskOutcomeObservations int            `json:"task_outcome_observations"`
	SwitchObservations      int            `json:"switch_observations"`
	ReplayedTaskTrials      int            `json:"replayed_task_trials"`
	SwitchObsWithCostValid  int            `json:"switch_obs_with_cost_valid"`
	UpwardStartSwitches     int            `json:"upward_start_switches"`
	MislabeledUpwardStarts  int            `json:"mislabeled_upward_starts"`
	CostValidTrials         int            `json:"cost_valid_trials"`
	CostInvalidTrials       int            `json:"cost_invalid_trials"`
	ReplayedSavingsValidN   int            `json:"replayed_savings_valid_n"`
	JevObservationsCount    int            `json:"jev_observations_count"`
	JevOutcomesCount        int            `json:"jev_outcomes_count"`
	JoinedEvaluationsCount  int            `json:"joined_evaluations_count"`
	PendingEvaluationsCount int            `json:"pending_evaluations_count"`
	ParamAuditTotalKeys     int            `json:"param_audit_total_keys"`
	TaskSwitchSeparationOK  bool           `json:"task_switch_separation_ok"`
	ZeroCostDuplicationOK   bool           `json:"zero_cost_duplication_ok"`
	UpwardStartLabelingOK   bool           `json:"upward_start_labeling_ok"`
	MissingSavingsGuardedOK bool           `json:"missing_savings_guarded_ok"`
	ParamAudit21OK          bool           `json:"param_audit_21_ok"`
	AllChecksPassed         bool           `json:"all_checks_passed"`
}

// AAParityArmStats tracks per-(experiment_id, arm) trace parity statistics.
// Pointer-containing fields precede scalar fields for GC efficiency.
type AAParityArmStats struct {
	ExperimentID   string `json:"experiment_id"`
	Arm            string `json:"arm"`
	Traces         int    `json:"traces"`
	CompleteTraces int    `json:"complete_traces"`
	FlagReadCount  int    `json:"flag_read_count"`
	ShadowDiffs    int    `json:"shadow_diffs"`
}

// ShadowMismatchBreakdown classifies live-vs-replay mismatches by root cause,
// explicitly separating historical pre-p2c_t1 intra-bucket churn from genuine mismatches.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ShadowMismatchBreakdown struct {
	Reason         string   `json:"reason"`
	Classification string   `json:"classification"`
	Description    string   `json:"description"`
	SampleDetails  []string `json:"sample_details,omitempty"`
	Count          int      `json:"count"`
}

// E0EntryPointStats summarizes Phase 2 E0 exposure and live-vs-replay parity
// for one routing entry point. Pointer-containing fields precede scalar fields.
type E0EntryPointStats struct {
	EntryPoint                    string  `json:"entry_point"`
	FlagActuallyReadPct           float64 `json:"flag_actually_read_pct"`
	ShadowReplayParityPct         float64 `json:"shadow_replay_parity_pct"`
	AdjustedShadowReplayParityPct float64 `json:"adjusted_shadow_replay_parity_pct"`
	ShadowDiffRatePct             float64 `json:"shadow_diff_rate_pct"`
	Traces                        int     `json:"traces"`
	CompleteTraces                int     `json:"complete_traces"`
	IncompleteTraces              int     `json:"incomplete_traces"`
	ProvisionalTraces             int     `json:"provisional_traces"`
	FlagActuallyReadCount         int     `json:"flag_actually_read_count"`
	Phase2ActiveTraces            int     `json:"phase2_active_traces"`
	ControlArmTraces              int     `json:"control_arm_traces"`
	TreatmentArmTraces            int     `json:"treatment_arm_traces"`
	BaselineParityMatches         int     `json:"baseline_parity_matches"`
	BaselineMismatches            int     `json:"baseline_mismatches"`
	ShadowRecordedTraces          int     `json:"shadow_recorded_traces"`
	ShadowReplayMatches           int     `json:"shadow_replay_matches"`
	ShadowReplayMismatches        int     `json:"shadow_replay_mismatches"`
	HistoricalIntraBucketChurn    int     `json:"historical_intra_bucket_churn"`
	GenuineShadowMismatches       int     `json:"genuine_shadow_mismatches"`
	ShadowRecommendedDiffs        int     `json:"shadow_recommended_diffs"`
	Canonical                     bool    `json:"canonical"`
}

// E0ExposureMatrix summarizes Phase 2 E0 uniform exposure and live-vs-replay parity
// across all 7 canonical entry points plus root-cause mismatch breakdown.
// Pointer-containing fields precede scalar fields for GC efficiency.
type E0ExposureMatrix struct {
	EntryPoints                   []E0EntryPointStats       `json:"entry_points"`
	MismatchBreakdown             []ShadowMismatchBreakdown `json:"mismatch_breakdown,omitempty"`
	Status                        string                    `json:"status"`
	Summary                       string                    `json:"summary"`
	TotalFlagActuallyReadPct      float64                   `json:"total_flag_actually_read_pct"`
	RawShadowReplayParityPct      float64                   `json:"raw_shadow_replay_parity_pct"`
	AdjustedShadowReplayParityPct float64                   `json:"adjusted_shadow_replay_parity_pct"`
	TotalTraces                   int                       `json:"total_traces"`
	CompleteTraces                int                       `json:"complete_traces"`
	TotalFlagActuallyReadCount    int                       `json:"total_flag_actually_read_count"`
	ShadowRecordedTraces          int                       `json:"shadow_recorded_traces"`
	ShadowReplayMatches           int                       `json:"shadow_replay_matches"`
	ShadowReplayMismatches        int                       `json:"shadow_replay_mismatches"`
	HistoricalIntraBucketChurn    int                       `json:"historical_intra_bucket_churn"`
	GenuineShadowMismatches       int                       `json:"genuine_shadow_mismatches"`
	BaselineMismatches            int                       `json:"baseline_mismatches"`
	CanonicalEntryPointsCovered   int                       `json:"canonical_entry_points_covered"`
	CanonicalEntryPointsRead100   int                       `json:"canonical_entry_points_read_100"`
	AllCanonicalCovered           bool                      `json:"all_canonical_covered"`
}

// E1ProtectionReasonCount tracks counts of protected traces by protection reason.
// Pointer-containing fields precede scalar fields for GC efficiency.
type E1ProtectionReasonCount struct {
	Reason string `json:"reason"`
	Count  int    `json:"count"`
}

// E1CohortStats holds Flash Next first-call share and baseline metrics for an E1 cohort stratum.
// Pointer-containing fields precede scalar fields for GC efficiency.
type E1CohortStats struct {
	Cohort                      string  `json:"cohort"`
	BaselineFlashNextSharePct   float64 `json:"baseline_flash_next_share_pct"`
	ShadowFlashNextSharePct     float64 `json:"shadow_flash_next_share_pct"`
	FirstCallFlashNextSharePct  float64 `json:"first_call_flash_next_share_pct"`
	FirstCallVsBaselineDeltaPct float64 `json:"first_call_vs_baseline_delta_pct"`
	E1ReliefGrantedPct          float64 `json:"e1_relief_granted_pct"`
	Traces                      int     `json:"traces"`
	CanaryTraces                int     `json:"canary_traces"`
	BaselineFlashNextCount      int     `json:"baseline_flash_next_count"`
	ShadowFlashNextCount        int     `json:"shadow_flash_next_count"`
	FirstCallKnownCount         int     `json:"first_call_known_count"`
	FirstCallFlashNextCount     int     `json:"first_call_flash_next_count"`
	E1ReliefGrantedCount        int     `json:"e1_relief_granted_count"`
}

// E1CanaryArmStats aggregates arm-level outcomes, rework, WTU, and Flash Next share
// within the E1-eligible canary cohort. Pointer-containing fields precede scalar fields.
type E1CanaryArmStats struct {
	Arm                         string  `json:"arm"`
	BaselineFlashNextSharePct   float64 `json:"baseline_flash_next_share_pct"`
	FirstCallFlashNextSharePct  float64 `json:"first_call_flash_next_share_pct"`
	FirstCallVsBaselineDeltaPct float64 `json:"first_call_vs_baseline_delta_pct"`
	AcceptanceRatePct           float64 `json:"acceptance_rate_pct"`
	Gen1AcceptanceRatePct       float64 `json:"gen1_acceptance_rate_pct"`
	ReworkRatePct               float64 `json:"rework_rate_pct"`
	MeanWTUPerTask              float64 `json:"mean_wtu_per_task"`
	TotalWTUEst                 float64 `json:"total_wtu_est"`
	MeanCallsPerTask            float64 `json:"mean_calls_per_task"`
	Traces                      int     `json:"traces"`
	UniqueTasks                 int     `json:"unique_tasks"`
	E1ReliefGrantedCount        int     `json:"e1_relief_granted_count"`
	FirstCallKnownCount         int     `json:"first_call_known_count"`
	FirstCallFlashNextCount     int     `json:"first_call_flash_next_count"`
	BaselineFlashNextCount      int     `json:"baseline_flash_next_count"`
	ResolvedOutcomes            int     `json:"resolved_outcomes"`
	PendingOrMaskedOutcomes     int     `json:"pending_or_masked_outcomes"`
	AcceptedTasks               int     `json:"accepted_tasks"`
	Gen1AcceptedTasks           int     `json:"gen1_accepted_tasks"`
	ReworkTasks                 int     `json:"rework_tasks"`
	TasksWithWTU                int     `json:"tasks_with_wtu"`
	ValidWTUSegments            int     `json:"valid_wtu_segments"`
	TasksWithCalls              int     `json:"tasks_with_calls"`
	TotalModelCalls             int     `json:"total_model_calls"`
	AcceptanceKnown             bool    `json:"acceptance_known"`
	WTUKnown                    bool    `json:"wtu_known"`
}

// E1ArmDeltas captures treatment minus control deltas on the E1-eligible canary cohort.
// Pure scalar struct.
type E1ArmDeltas struct {
	FlashNextFirstCallShareDeltaPct float64 `json:"flash_next_first_call_share_delta_pct"`
	AcceptanceRateDeltaPct          float64 `json:"acceptance_rate_delta_pct"`
	Gen1AcceptanceRateDeltaPct      float64 `json:"gen1_acceptance_rate_delta_pct"`
	ReworkRateDeltaPct              float64 `json:"rework_rate_delta_pct"`
	MeanWTUPerTaskDelta             float64 `json:"mean_wtu_per_task_delta"`
	MeanWTUPerTaskDeltaPct          float64 `json:"mean_wtu_per_task_delta_pct"`
	MeanCallsPerTaskDelta           float64 `json:"mean_calls_per_task_delta"`
	FirstCallDeltaKnown             bool    `json:"first_call_delta_known"`
	AcceptanceDeltaKnown            bool    `json:"acceptance_delta_known"`
	ReworkDeltaKnown                bool    `json:"rework_delta_known"`
	WTUDeltaKnown                   bool    `json:"wtu_delta_known"`
}

// E1PassStopGate describes one explicit Phase 2 E1 pass/stop decision gate.
// Pointer-containing fields precede scalar fields for GC efficiency.
type E1PassStopGate struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail"`
}

// E1CohortReadout summarizes Phase 2 E1 eligible-vs-protected stratification,
// baseline vs Flash Next first-call share, canary control vs treatment deltas,
// and explicit pass/stop gates. Pointer-containing fields precede scalar fields.
type E1CohortReadout struct {
	ProtectionBreakdown []E1ProtectionReasonCount `json:"protection_breakdown,omitempty"`
	Gates               []E1PassStopGate          `json:"gates"`
	Control             E1CanaryArmStats          `json:"control"`
	Treatment           E1CanaryArmStats          `json:"treatment"`
	Eligible            E1CohortStats             `json:"eligible"`
	Protected           E1CohortStats             `json:"protected"`
	ExperimentIDs       []string                  `json:"experiment_ids,omitempty"`
	GateStatus          string                    `json:"gate_status"`
	GateSummary         string                    `json:"gate_summary"`
	Deltas              E1ArmDeltas               `json:"deltas"`
	TotalTraces         int                       `json:"total_traces"`
	CanaryTraces        int                       `json:"canary_traces"`
	ControlTraces       int                       `json:"control_traces"`
	TreatmentTraces     int                       `json:"treatment_traces"`
	MaxCanaryPct        int                       `json:"max_canary_pct"`
	ProtectedE1Leaks    int                       `json:"protected_e1_leaks"`
	ControlE1Leaks      int                       `json:"control_e1_leaks"`
	NonCanaryE1Leaks    int                       `json:"non_canary_e1_leaks"`
	CanaryDataPresent   bool                      `json:"canary_data_present"`
}

// AAParityReport summarizes baseline A/A parity and deterministic shadow re-evaluation
// across complete route traces.
// Pointer-containing fields precede scalar fields for GC efficiency.
type AAParityReport struct {
	ArmBreakdown                  []AAParityArmStats        `json:"arm_breakdown,omitempty"`
	MismatchDetails               []string                  `json:"mismatch_details,omitempty"`
	MismatchBreakdown             []ShadowMismatchBreakdown `json:"mismatch_breakdown,omitempty"`
	BaselineParityPct             float64                   `json:"baseline_parity_pct"`
	ShadowReplayParityPct         float64                   `json:"shadow_replay_parity_pct"`
	AdjustedShadowReplayParityPct float64                   `json:"adjusted_shadow_replay_parity_pct"`
	ShadowDiffRatePct             float64                   `json:"shadow_diff_rate_pct"`
	TotalTraces                   int                       `json:"total_traces"`
	CompleteTraces                int                       `json:"complete_traces"`
	IncompleteTraces              int                       `json:"incomplete_traces"`
	BaselineParityMatches         int                       `json:"baseline_parity_matches"`
	BaselineMismatches            int                       `json:"baseline_mismatches"`
	ShadowRecordedTraces          int                       `json:"shadow_recorded_traces"`
	ShadowReplayMatches           int                       `json:"shadow_replay_matches"`
	ShadowReplayMismatches        int                       `json:"shadow_replay_mismatches"`
	HistoricalIntraBucketChurn    int                       `json:"historical_intra_bucket_churn"`
	GenuineShadowMismatches       int                       `json:"genuine_shadow_mismatches"`
	ShadowRecommendedDiffs        int                       `json:"shadow_recommended_diffs"`
	ParityPassed                  bool                      `json:"parity_passed"`
	AdjustedParityPassed          bool                      `json:"adjusted_parity_passed"`
}

// UnknownFieldMask explicitly documents one missing/unmeasured historical field.
// Pointer-containing fields precede scalar fields for GC efficiency.
type UnknownFieldMask struct {
	Domain       string  `json:"domain"`
	Field        string  `json:"field"`
	Reason       string  `json:"reason"`
	MissingPct   float64 `json:"missing_pct"`
	MissingCount int     `json:"missing_count"`
	TotalCount   int     `json:"total_count"`
}

// UnknownMaskReport makes missing historical inputs, tables, and fields explicit so
// replay never fabricates zeros for unmeasured data.
// Pointer-containing fields precede scalar fields for GC efficiency.
type UnknownMaskReport struct {
	MissingInputs          []string           `json:"missing_inputs,omitempty"`
	MissingTables          []string           `json:"missing_tables,omitempty"`
	MaskedFields           []UnknownFieldMask `json:"masked_fields,omitempty"`
	HistoricalCompleteness float64            `json:"historical_completeness_pct"`
	AnyMasked              bool               `json:"any_masked"`
}

// DemandUncertaintyBand reports per-bucket demand-shortfall and stranded-surplus
// uncertainty bands derived via placement.EstimateDemandForecast.
// Pointer-containing fields precede scalar fields for GC efficiency.
type DemandUncertaintyBand struct {
	BucketID               string  `json:"bucket_id"`
	Unit                   string  `json:"unit"`
	DataBasis              string  `json:"data_basis"`
	ResetAtUTC             string  `json:"reset_at_utc,omitempty"`
	ForecastMaskReason     string  `json:"forecast_mask_reason,omitempty"`
	Capacity               float64 `json:"capacity"`
	RemainingUnits         float64 `json:"remaining_units"`
	TargetReserveUnits     float64 `json:"target_reserve_units"`
	OutstandingCommitUnits float64 `json:"outstanding_commit_units"`
	SpendableUnits         float64 `json:"spendable_units"`
	HoursToReset           float64 `json:"hours_to_reset"`
	DemandCallsLow         float64 `json:"demand_calls_low"`
	DemandCallsMid         float64 `json:"demand_calls_mid"`
	DemandCallsHigh        float64 `json:"demand_calls_high"`
	ShortfallLow           float64 `json:"shortfall_low"`
	ShortfallMid           float64 `json:"shortfall_mid"`
	ShortfallHigh          float64 `json:"shortfall_high"`
	StrandedLow            float64 `json:"stranded_low"`
	StrandedMid            float64 `json:"stranded_mid"`
	StrandedHigh           float64 `json:"stranded_high"`
	QueuedReadyTasks       int     `json:"queued_ready_tasks"`
	WorkClassCount         int     `json:"work_class_count"`
	PooledFallback         bool    `json:"pooled_fallback"`
	ForecastMasked         bool    `json:"forecast_masked"`
}

// ScorecardGate is a single Go/No-Go gate check in the Phase 1 scorecard.
// Pointer-containing fields precede scalar fields for GC efficiency.
type ScorecardGate struct {
	Name   string `json:"name"`
	Status string `json:"status"`
	Detail string `json:"detail"`
}

// Phase1Scorecard summarizes all Phase 1 Go/No-Go gates and the overall verdict.
// Pointer-containing fields precede scalar fields for GC efficiency.
type Phase1Scorecard struct {
	Gates              []ScorecardGate `json:"gates"`
	Verdict            string          `json:"verdict"`
	Summary            string          `json:"summary"`
	DuplicateEpochKeys int             `json:"duplicate_epoch_keys"`
	UnitMismatchCount  int             `json:"unit_mismatch_count"`
	PassCount          int             `json:"pass_count"`
	WarnCount          int             `json:"warn_count"`
	FailCount          int             `json:"fail_count"`
	InsufficientCount  int             `json:"insufficient_count"`
}

// --- Internal decoding structures (pointer-before-scalar layout) ---

type quotaLedgerLine struct {
	Buckets map[string]quotaLedgerBucket `json:"buckets"`
	TsUTC   string                       `json:"ts_utc"`
	Host    string                       `json:"host"`
	Status  string                       `json:"status"`
	Source  string                       `json:"source"`
	TsEpoch int64                        `json:"ts_epoch"`
}

type quotaLedgerBucket struct {
	DeltaUsedPct       *float64 `json:"delta_used_pct,omitempty"`
	DeltaUnitsBurned   *float64 `json:"delta_units_burned,omitempty"`
	BurnRatePctPerHr   *float64 `json:"burn_rate_pct_per_hr,omitempty"`
	BurnRateUnitsPerHr *float64 `json:"burn_rate_units_per_hr,omitempty"`
	Label              string   `json:"label"`
	Family             string   `json:"family,omitempty"`
	Unit               string   `json:"unit"`
	Period             string   `json:"period"`
	ResetTime          string   `json:"reset_time"`
	RemainingFraction  float64  `json:"remaining_fraction"`
	RemainingPct       float64  `json:"remaining_pct"`
	UsedPct            float64  `json:"used_pct"`
	Capacity           float64  `json:"capacity"`
	RemainingUnits     float64  `json:"remaining_units"`
	UsedUnits          float64  `json:"used_units"`
	SecondsToReset     int64    `json:"seconds_to_reset"`
	LiveModelCount     int      `json:"live_model_count"`
	EpochRolled        bool     `json:"epoch_rolled"`
}

type parsedLedgerRecord struct {
	Buckets map[string]quotaLedgerBucket
	Ts      time.Time
	Host    string
	Source  string
	LineNum int
}

type replayRouteFlags struct {
	TaperMode             string  `json:"taper_mode,omitempty"`
	AnnealingMode         string  `json:"annealing_mode,omitempty"`
	Phase2WindowMode      string  `json:"phase2_window_mode,omitempty"`
	Phase2ExperimentID    string  `json:"phase2_experiment_id,omitempty"`
	Phase2AssignedArm     string  `json:"phase2_assigned_arm,omitempty"`
	ComplexDemoteFloorPct float64 `json:"complex_demote_floor_pct"`
	HardFloor3PPct        float64 `json:"hard_floor_3p_pct"`
	HardFloorNon3PPct     float64 `json:"hard_floor_non3p_pct"`
	SoftFloorGooglePct    float64 `json:"soft_floor_google_pct"`
	SoftFloor3PPct        float64 `json:"soft_floor_3p_pct"`
	VerifierReservePct    float64 `json:"verifier_reserve_pct"`
	CriticalOffloadPct    float64 `json:"critical_offload_pct"`
	WTUSoftOffloadPct     float64 `json:"wtu_soft_offload_pct"`
	WTUOpBFloorPct        float64 `json:"wtu_op_b_floor_pct"`
	LiteQuotaFloorPct     float64 `json:"lite_quota_floor_pct"`
	Phase2CanaryPct       int     `json:"phase2_canary_pct,omitempty"`
	ShadowWindowPolicy    bool    `json:"shadow_window_policy"`
	PaceEnvelopeEnabled   bool    `json:"pace_envelope_enabled"`
	CallBalanceEnabled    bool    `json:"call_balance_enabled"`
	StrictCrossFamily     bool    `json:"strict_cross_family"`
	StartRoutingEnabled   bool    `json:"start_routing_enabled"`
	Phase2E1ReliefGranted bool    `json:"phase2_e1_relief_granted,omitempty"`
}

type replayRouteCandidate struct {
	ModelEnum           string  `json:"model_enum"`
	ModelLabel          string  `json:"model_label,omitempty"`
	Alias               string  `json:"alias,omitempty"`
	BucketID            string  `json:"bucket_id,omitempty"`
	Family              string  `json:"family,omitempty"`
	RejectReason        string  `json:"reject_reason,omitempty"`
	Score               float64 `json:"score,omitempty"`
	QuotaPct            float64 `json:"quota_pct"`
	Rank                int     `json:"rank"`
	QualityEligible     bool    `json:"quality_eligible"`
	StrictFamilyBlocked bool    `json:"strict_family_blocked,omitempty"`
	RankFloorBlocked    bool    `json:"rank_floor_blocked,omitempty"`
	ReworkBlocked       bool    `json:"rework_blocked,omitempty"`
	SameWindow          bool    `json:"same_window,omitempty"`
}

type replayRouteBucket struct {
	ResetAt                time.Time `json:"reset_at,omitempty"`
	BucketID               string    `json:"bucket_id"`
	Family                 string    `json:"family,omitempty"`
	Unit                   string    `json:"unit,omitempty"`
	Window                 string    `json:"window,omitempty"`
	Capacity               float64   `json:"capacity,omitempty"`
	QuotaPct               float64   `json:"quota_pct"`
	RemainingUnits         float64   `json:"remaining_units,omitempty"`
	TargetReserveUnits     float64   `json:"target_reserve_units,omitempty"`
	OutstandingCommitUnits float64   `json:"outstanding_commit_units,omitempty"`
	WindowHours            float64   `json:"window_hours"`
	FreezeFloorPct         float64   `json:"freeze_floor_pct"`
	SoftFloorPct           float64   `json:"soft_floor_pct"`
	VerifierReservePct     float64   `json:"verifier_reserve_pct,omitempty"`
	Recent429s             int       `json:"recent_429s,omitempty"`
	QuotaKnown             bool      `json:"quota_known"`
	Fresh                  bool      `json:"fresh"`
	KnownDeadline          bool      `json:"known_deadline"`
	Expired                bool      `json:"expired,omitempty"`
	Frozen                 bool      `json:"frozen,omitempty"`
	Degraded               bool      `json:"degraded,omitempty"`
	VerifierReserveActive  bool      `json:"verifier_reserve_active,omitempty"`
}

type replayAssignment struct {
	ExperimentID string
	UnitKey      string
	Arm          string
	AssignedAtNs int64
}

type replayExpTrial struct {
	TrialID       string
	ExperimentID  string
	Arm           string
	SwarmID       string
	TaskName      string
	BucketID      string
	CreatedAtNs   int64
	CompletedAtNs int64
}

type replayJevObs struct {
	DecisionID  string
	Hook        string
	CreatedAtNs int64
	Blocked     bool
}

type replayJevOutcome struct {
	DecisionID     string
	ActualLabel    string
	CreatedAtNs    int64
	HasSuccess     bool
	OutcomeSuccess bool
}

type replaySwarmTask struct {
	SwarmID       string
	TaskName      string
	Status        string
	CostTier      string
	Generation    uint64
	CreatedAtNs   int64
	CompletedAtNs int64
	InFlightCut   bool
	ReadOnly      bool
}

type replayData struct {
	Ledger          []parsedLedgerRecord
	CycleSummaries  []decisions.QuotaCycleSummary
	UsageSegments   []decisions.UsageSegment
	BurnTicks       []decisions.QuotaBurnTick
	RouteTraces     []decisions.RouteTrace
	Events429       []decisions.Quota429Event
	Overshoots      []decisions.QuotaOvershoot
	RoutingEvents   []decisions.RoutingEvent
	Assignments     []replayAssignment
	ExpTrials       []replayExpTrial
	TaperTrials     []decisions.TaperTrial
	JevObservations []replayJevObs
	JevOutcomes     map[string]replayJevOutcome
	SwarmTasks      []replaySwarmTask
	SwarmDBPaths    []string
	MissingTables   []string
	MaskedFields    []UnknownFieldMask
	Excluded        map[string]int
	RowCounts       map[string]int
	FutureTaskDone  map[string]bool
	CutoffMaskedTpr int
	PendingTpr      int
	SwarmMembers    int
	SwarmDBsLoaded  int
	DecisionsLoaded bool
	LedgerLoaded    bool
}

// Run executes a strictly read-only, deterministic offline replay and produces the
// Phase 1 Go/No-Go Scorecard.
func Run(ctx context.Context, cfg Config) (Report, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}

	explicitCutoff := !cfg.Cutoff.IsZero()
	cutoffUTC := cfg.Cutoff.UTC()
	cutoffSource := "explicit"
	if !explicitCutoff {
		derived, err := deriveMaxInputTimestamp(ctx, cfg)
		if err != nil {
			return Report{}, err
		}
		cutoffUTC = derived.UTC()
		cutoffSource = "derived_max_input_ts"
	}
	cutoffNs := cutoffUTC.UnixNano()

	data, err := loadReplayData(ctx, cfg, cutoffUTC, cutoffNs)
	if err != nil {
		return Report{}, err
	}

	report := Report{
		SchemaVersion: ReportSchemaVersion,
		CutoffUTC:     cutoffUTC.Format(time.RFC3339Nano),
		CutoffSource:  cutoffSource,
		Inputs: InputSummary{
			DecisionsDBPath:     strings.TrimSpace(cfg.DecisionsDBPath),
			QuotaLedgerPath:     strings.TrimSpace(cfg.QuotaLedgerPath),
			SwarmsDir:           strings.TrimSpace(cfg.SwarmsDir),
			SwarmDBPaths:        data.SwarmDBPaths,
			ExcludedAfterCutoff: data.Excluded,
			RowCounts:           data.RowCounts,
			SwarmDBsLoaded:      data.SwarmDBsLoaded,
			DecisionsDBLoaded:   data.DecisionsLoaded,
			QuotaLedgerLoaded:   data.LedgerLoaded,
			ReadOnlyMode:        true,
		},
	}

	windows, dupEpochs := buildWindowFunnels(cfg.ScopeKey, data)
	report.Windows = windows

	nativeUsage, unitMismatches := buildNativeUnitUsage(data)
	report.NativeUsage = nativeUsage

	policyAudit := runPolicyOptAudit(data)
	report.PolicyOpt = policyAudit

	aaParity, e0Matrix, traceMasks := runAAParityAndE0Matrix(data)
	report.AAParity = aaParity
	report.E0Matrix = e0Matrix
	data.MaskedFields = append(data.MaskedFields, traceMasks...)

	uncertainty, forecastMasks := buildDemandUncertaintyBands(data, cutoffUTC)
	report.Uncertainty = uncertainty
	data.MaskedFields = append(data.MaskedFields, forecastMasks...)

	report.E1Readout = buildE1CohortReadout(data)
	report.UnknownMask = buildUnknownMaskReport(cfg, data)
	report.Scorecard = buildPhase1Scorecard(report, dupEpochs, unitMismatches)

	digest, err := computeReportDigest(report)
	if err != nil {
		return Report{}, err
	}
	report.ReportDigest = digest
	return report, nil
}

// RenderJSON renders r as canonical, deterministically sorted indented JSON.
func RenderJSON(r Report) ([]byte, error) {
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("replay: marshal json: %w", err)
	}
	return append(raw, '\n'), nil
}

// RenderMarkdown renders r as a deterministic human-readable Phase 1 Go/No-Go Scorecard.
func RenderMarkdown(r Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Phase 1 Quota & PolicyOpt Offline Replay Scorecard\n\n")
	fmt.Fprintf(&b, "- **Schema**: `%s`\n", r.SchemaVersion)
	fmt.Fprintf(&b, "- **Verdict**: **%s** — %s\n", r.Scorecard.Verdict, r.Scorecard.Summary)
	fmt.Fprintf(&b, "- **Cutoff (UTC)**: `%s` (`%s`)\n", r.CutoffUTC, r.CutoffSource)
	fmt.Fprintf(&b, "- **Read-Only Mode**: `%t` | **Report Digest**: `%s`\n", r.Inputs.ReadOnlyMode, r.ReportDigest)
	fmt.Fprintf(&b, "- **Inputs**: decisions_db=`%t`, quota_ledger=`%t`, swarm_dbs=`%d`\n\n",
		r.Inputs.DecisionsDBLoaded, r.Inputs.QuotaLedgerLoaded, r.Inputs.SwarmDBsLoaded)

	// Scorecard Gates
	b.WriteString("## Go/No-Go Gates\n\n")
	b.WriteString("| Gate | Status | Detail |\n")
	b.WriteString("| --- | --- | --- |\n")
	for _, g := range r.Scorecard.Gates {
		fmt.Fprintf(&b, "| `%s` | **%s** | %s |\n", g.Name, g.Status, escapeMD(g.Detail))
	}
	b.WriteString("\n")

	// Per-Window Funnel
	b.WriteString("## Per-Window Funnel\n\n")
	if len(r.Windows) == 0 {
		b.WriteString("_No quota windows observed at or before cutoff._\n\n")
	} else {
		b.WriteString("| Bucket | Unit | Source | Evidence / Confidence | Unused % | Reset % | Traces (Comp) | Shadow Diffs | 429s | Overshoots | Tasks (Acc/Rej) |\n")
		b.WriteString("| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
		for _, w := range r.Windows {
			fmt.Fprintf(&b, "| `%s` | `%s` | %s | %s / %s | %.2f%% | %.2f%% | %d (%d) | %d | %d | %d | %d (%d/%d) |\n",
				w.BucketID, nonEmpty(w.Unit, "unknown"), w.Source, w.EvidenceSource, w.Confidence,
				w.ExpiredUnusedPct, w.ResetToPct,
				w.RouteTracesTotal, w.RouteTracesComplete, w.ShadowDiffCount,
				w.Event429Count, w.OvershootCount,
				w.SwarmTasksCreated, w.SwarmTasksAccepted, w.SwarmTasksRejected)
		}
		b.WriteString("\n")
	}

	// Native-Unit Usage & Residual
	b.WriteString("## Native-Unit Usage & Burn Residual\n\n")
	if len(r.NativeUsage) == 0 {
		b.WriteString("_No native-unit usage segments or burn ticks observed at or before cutoff._\n\n")
	} else {
		b.WriteString("| Bucket | Unit | Valid/Invalid Segs | Calls | WTU Est | Local Delta | Signed Residual | Residual Ratio | Mean Cov % |\n")
		b.WriteString("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
		for _, u := range r.NativeUsage {
			fmt.Fprintf(&b, "| `%s` | `%s` | %d/%d | %d | %.2f | %.2f | %+.2f | %.3f | %.1f%% |\n",
				u.BucketID, nonEmpty(u.Unit, "unknown"), u.ValidSegments, u.InvalidSegments,
				u.TotalModelCalls, u.TotalWTUEst, u.SumKnownLocalDelta, u.SumSignedResidual,
				u.ResidualRatio, u.MeanCoveragePct)
		}
		b.WriteString("\n")
	}

	// PolicyOpt Audit
	p := r.PolicyOpt
	b.WriteString("## PolicyOpt Task-vs-Switch & 21-Param Audit\n\n")
	fmt.Fprintf(&b, "- Trials: total=%d, eligible_completed=%d, pending=%d, incomplete=%d, cutoff_masked=%d\n",
		p.TotalTaperTrials, p.EligibleCompletedTrials, p.PendingTaperTrials, p.IncompleteTaperTrials, p.CutoffMaskedTrials)
	fmt.Fprintf(&b, "- Observations: task_outcomes=%d, switches=%d (replayed_trials=%d, switch_obs_with_cost_valid=%d)\n",
		p.TaskOutcomeObservations, p.SwitchObservations, p.ReplayedTaskTrials, p.SwitchObsWithCostValid)
	fmt.Fprintf(&b, "- Upward cold starts: detected=%d, mislabeled_down=%d\n",
		p.UpwardStartSwitches, p.MislabeledUpwardStarts)
	fmt.Fprintf(&b, "- Cost accounting: valid_trials=%d, invalid_trials=%d, raw_usd=%.4f, replayed_usd=%.4f, delta=%.6f, savings_valid_n=%d\n",
		p.CostValidTrials, p.CostInvalidTrials, p.RawValidTrialCostUSD, p.ReplayedTaskCostUSD, p.CostDeltaUSD, p.ReplayedSavingsValidN)
	fmt.Fprintf(&b, "- 21-Param Consumer Audit: ok=`%t` (total=%d, per_profile_live=%d, global_default_only=%d, unconsumed=%d)\n\n",
		p.ParamAudit21OK, p.ParamAuditTotalKeys,
		p.ParamScopeCounts[string(policyopt.ParamScopePerProfileLive)],
		p.ParamScopeCounts[string(policyopt.ParamScopeGlobalDefaultOnly)],
		p.ParamScopeCounts[string(policyopt.ParamScopeUnconsumed)])

	// A/A Parity
	aa := r.AAParity
	b.WriteString("## Route Trace A/A Parity\n\n")
	fmt.Fprintf(&b, "- Traces: total=%d, complete=%d, incomplete=%d\n", aa.TotalTraces, aa.CompleteTraces, aa.IncompleteTraces)
	fmt.Fprintf(&b, "- Baseline A/A Parity: %d/%d (%.2f%%, mismatches=%d)\n",
		aa.BaselineParityMatches, aa.CompleteTraces, aa.BaselineParityPct, aa.BaselineMismatches)
	fmt.Fprintf(&b, "- Shadow Re-evaluation (raw): recorded=%d, replay_matches=%d, replay_mismatches=%d (%.2f%%), shadow_diffs=%d (%.2f%%)\n",
		aa.ShadowRecordedTraces, aa.ShadowReplayMatches, aa.ShadowReplayMismatches,
		aa.ShadowReplayParityPct, aa.ShadowRecommendedDiffs, aa.ShadowDiffRatePct)
	fmt.Fprintf(&b, "- Shadow Root-Cause Adjusted Parity: %.2f%% (historical_p2c_t1_intra_bucket_churn=%d, genuine_mismatches=%d)\n\n",
		aa.AdjustedShadowReplayParityPct, aa.HistoricalIntraBucketChurn, aa.GenuineShadowMismatches)

	// Phase 2 E0 Entry-Point Exposure Matrix
	e0 := r.E0Matrix
	b.WriteString("## Phase 2 E0 Entry-Point Exposure Matrix\n\n")
	fmt.Fprintf(&b, "- Status: **%s** — %s\n", e0.Status, e0.Summary)
	fmt.Fprintf(&b, "- Canonical Entry Points Covered: %d/%d (`all_canonical_covered=%t`), Total `flag_actually_read`: %d/%d (%.2f%%)\n",
		e0.CanonicalEntryPointsCovered, len(canonicalRouteEntryPoints), e0.AllCanonicalCovered,
		e0.TotalFlagActuallyReadCount, e0.TotalTraces, e0.TotalFlagActuallyReadPct)
	b.WriteString("\n| Entry Point | Traces (Comp) | Flag Read % | Phase2 Active (C/T) | Shadow Rec | Matches | Mismatches | Raw Parity % | Hist p2c_t1 Churn | Genuine Mismatch |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, ep := range e0.EntryPoints {
		fmt.Fprintf(&b, "| `%s` | %d (%d) | %.2f%% | %d (%d/%d) | %d | %d | %d | %.2f%% | %d | %d |\n",
			escapeMD(ep.EntryPoint), ep.Traces, ep.CompleteTraces, ep.FlagActuallyReadPct,
			ep.Phase2ActiveTraces, ep.ControlArmTraces, ep.TreatmentArmTraces,
			ep.ShadowRecordedTraces, ep.ShadowReplayMatches, ep.ShadowReplayMismatches,
			ep.ShadowReplayParityPct, ep.HistoricalIntraBucketChurn, ep.GenuineShadowMismatches)
	}
	if len(e0.MismatchBreakdown) > 0 {
		b.WriteString("\n### E0 Live-vs-Replay Mismatch Root-Cause Breakdown\n\n")
		b.WriteString("| Reason | Classification | Count | Description |\n")
		b.WriteString("| --- | --- | ---: | --- |\n")
		for _, mb := range e0.MismatchBreakdown {
			fmt.Fprintf(&b, "| `%s` | `%s` | %d | %s |\n",
				escapeMD(mb.Reason), escapeMD(mb.Classification), mb.Count, escapeMD(mb.Description))
		}
	}
	b.WriteString("\n")

	// Phase 2 E1 Eligible-Cohort Readout
	e1 := r.E1Readout
	b.WriteString("## Phase 2 E1 Eligible-Cohort Readout\n\n")
	fmt.Fprintf(&b, "- Gate Status: **%s** — %s\n", e1.GateStatus, e1.GateSummary)
	fmt.Fprintf(&b, "- Traces: total=%d, eligible=%d, protected=%d, canary=%d (control=%d, treatment=%d, max_canary_pct=%d%%, protected_e1_leaks=%d, control_e1_leaks=%d, non_canary_e1_leaks=%d)\n\n",
		e1.TotalTraces, e1.Eligible.Traces, e1.Protected.Traces, e1.CanaryTraces,
		e1.ControlTraces, e1.TreatmentTraces, e1.MaxCanaryPct, e1.ProtectedE1Leaks, e1.ControlE1Leaks, e1.NonCanaryE1Leaks)
	b.WriteString("| Cohort | Traces | Canary | E1 Relief Granted | Baseline Flash Share % | First-Call Known | First-Call Flash Share % | Delta vs Baseline |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, cs := range []E1CohortStats{e1.Eligible, e1.Protected} {
		fmt.Fprintf(&b, "| `%s` | %d | %d | %d (%.2f%%) | %.2f%% | %d | %.2f%% | %+.2fpp |\n",
			cs.Cohort, cs.Traces, cs.CanaryTraces, cs.E1ReliefGrantedCount, cs.E1ReliefGrantedPct,
			cs.BaselineFlashNextSharePct, cs.FirstCallKnownCount, cs.FirstCallFlashNextSharePct, cs.FirstCallVsBaselineDeltaPct)
	}
	if e1.CanaryDataPresent {
		b.WriteString("\n### E1 Eligible Canary Arm Comparison (Treatment vs Control)\n\n")
		b.WriteString("| Arm | Traces (Tasks) | E1 Relief | Baseline Flash % | First-Call Flash % | Resolved (Pending) | Accept % | Rework % | WTU/Task |\n")
		b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
		for _, arm := range []E1CanaryArmStats{e1.Control, e1.Treatment} {
			wtuStr := "_unmeasured_"
			if arm.WTUKnown {
				wtuStr = fmt.Sprintf("%.3f", arm.MeanWTUPerTask)
			}
			accStr, rewStr := "_unmeasured_", "_unmeasured_"
			if arm.AcceptanceKnown {
				accStr = fmt.Sprintf("%.2f%%", arm.AcceptanceRatePct)
				rewStr = fmt.Sprintf("%.2f%%", arm.ReworkRatePct)
			}
			fmt.Fprintf(&b, "| `%s` | %d (%d) | %d | %.2f%% | %.2f%% (%d/%d) | %d (%d) | %s | %s | %s |\n",
				arm.Arm, arm.Traces, arm.UniqueTasks, arm.E1ReliefGrantedCount,
				arm.BaselineFlashNextSharePct, arm.FirstCallFlashNextSharePct, arm.FirstCallFlashNextCount, arm.FirstCallKnownCount,
				arm.ResolvedOutcomes, arm.PendingOrMaskedOutcomes, accStr, rewStr, wtuStr)
		}
		fmt.Fprintf(&b, "\n- Treatment minus Control Deltas: flash_first_call=%+.2fpp (known=`%t`), acceptance=%+.2fpp (known=`%t`), rework=%+.2fpp (known=`%t`), wtu_per_task=%+.3f / %+.2f%% (known=`%t`)\n",
			e1.Deltas.FlashNextFirstCallShareDeltaPct, e1.Deltas.FirstCallDeltaKnown,
			e1.Deltas.AcceptanceRateDeltaPct, e1.Deltas.AcceptanceDeltaKnown,
			e1.Deltas.ReworkRateDeltaPct, e1.Deltas.ReworkDeltaKnown,
			e1.Deltas.MeanWTUPerTaskDelta, e1.Deltas.MeanWTUPerTaskDeltaPct, e1.Deltas.WTUDeltaKnown)
	}
	b.WriteString("\n### E1 Pass/Stop Gates\n\n")
	b.WriteString("| Gate | Status | Detail |\n")
	b.WriteString("| --- | --- | --- |\n")
	for _, g := range e1.Gates {
		fmt.Fprintf(&b, "| `%s` | **%s** | %s |\n", g.Name, g.Status, escapeMD(g.Detail))
	}
	b.WriteString("\n")

	// Demand-Shortfall Uncertainty Bands
	b.WriteString("## Demand-Shortfall Uncertainty Bands\n\n")
	if len(r.Uncertainty) == 0 {
		b.WriteString("_No pre-cutoff bucket state available for demand forecasting._\n\n")
	} else {
		b.WriteString("| Bucket | Unit | Hrs Left | Spendable | Demand [Low, Mid, High] | Shortfall [Low, Mid, High] | Stranded [Low, Mid, High] | Basis |\n")
		b.WriteString("| --- | --- | ---: | ---: | --- | --- | --- | --- |\n")
		for _, u := range r.Uncertainty {
			if u.ForecastMasked {
				fmt.Fprintf(&b, "| `%s` | `%s` | %.2f | %.1f | _masked (%s)_ | _masked_ | _masked_ | %s |\n",
					u.BucketID, nonEmpty(u.Unit, "unknown"), u.HoursToReset, u.SpendableUnits, escapeMD(u.ForecastMaskReason), u.DataBasis)
				continue
			}
			fmt.Fprintf(&b, "| `%s` | `%s` | %.2f | %.1f | [%.1f, %.1f, %.1f] | [%.1f, %.1f, %.1f] | [%.1f, %.1f, %.1f] | %s |\n",
				u.BucketID, u.Unit, u.HoursToReset, u.SpendableUnits,
				u.DemandCallsLow, u.DemandCallsMid, u.DemandCallsHigh,
				u.ShortfallLow, u.ShortfallMid, u.ShortfallHigh,
				u.StrandedLow, u.StrandedMid, u.StrandedHigh, u.DataBasis)
		}
		b.WriteString("\n")
	}

	// Unknown Mask
	b.WriteString("## Unknown Mask (Missing Historical Inputs & Fields)\n\n")
	fmt.Fprintf(&b, "- Historical completeness: `%.1f%%` (any_masked=`%t`)\n", r.UnknownMask.HistoricalCompleteness, r.UnknownMask.AnyMasked)
	if len(r.UnknownMask.MissingInputs) > 0 {
		fmt.Fprintf(&b, "- Missing inputs: `%s`\n", strings.Join(r.UnknownMask.MissingInputs, "`, `"))
	}
	if len(r.UnknownMask.MissingTables) > 0 {
		fmt.Fprintf(&b, "- Missing tables: `%s`\n", strings.Join(r.UnknownMask.MissingTables, "`, `"))
	}
	if len(r.UnknownMask.MaskedFields) > 0 {
		b.WriteString("\n| Domain | Field | Missing / Total | Missing % | Reason |\n")
		b.WriteString("| --- | --- | ---: | ---: | --- |\n")
		for _, m := range r.UnknownMask.MaskedFields {
			fmt.Fprintf(&b, "| `%s` | `%s` | %d / %d | %.1f%% | %s |\n",
				m.Domain, m.Field, m.MissingCount, m.TotalCount, m.MissingPct, escapeMD(m.Reason))
		}
	}
	b.WriteString("\n")

	// Cutoff exclusions
	b.WriteString("## Cutoff Isolation Exclusions\n\n")
	exKeys := make([]string, 0, len(r.Inputs.ExcludedAfterCutoff))
	for k := range r.Inputs.ExcludedAfterCutoff {
		exKeys = append(exKeys, k)
	}
	sort.Strings(exKeys)
	totalEx := 0
	for _, k := range exKeys {
		totalEx += r.Inputs.ExcludedAfterCutoff[k]
	}
	fmt.Fprintf(&b, "- Total future records excluded (`> cutoff`): `%d`\n", totalEx)
	for _, k := range exKeys {
		if n := r.Inputs.ExcludedAfterCutoff[k]; n > 0 {
			fmt.Fprintf(&b, "  - `%s`: `%d`\n", k, n)
		}
	}
	return b.String()
}

func computeReportDigest(r Report) (string, error) {
	r.ReportDigest = ""
	raw, err := json.Marshal(r)
	if err != nil {
		return "", fmt.Errorf("replay: compute digest: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// --- Read-only SQLite helpers ---

func detectSQLiteDriver() string {
	registered := sql.Drivers()
	for _, cand := range []string{"sqlite", "sqlite3", "sqlite_wal"} {
		if slices.Contains(registered, cand) {
			return cand
		}
	}
	return ""
}

func openSQLiteReadOnly(ctx context.Context, dbPath string) (*sql.DB, error) {
	clean := strings.TrimSpace(dbPath)
	if clean == "" {
		return nil, errors.New("replay: empty sqlite path")
	}
	info, err := os.Stat(clean)
	if err != nil {
		return nil, fmt.Errorf("replay: stat sqlite %q: %w", clean, err)
	}
	if info.IsDir() {
		return nil, fmt.Errorf("replay: sqlite path %q is a directory", clean)
	}
	driver := detectSQLiteDriver()
	if driver == "" {
		return nil, errors.New("replay: no SQLite database/sql driver registered")
	}
	target := canonicalizePath(clean)
	absPath, err := filepath.Abs(target)
	if err != nil {
		return nil, fmt.Errorf("replay: abs sqlite path %q: %w", clean, err)
	}
	slash := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slash, "/") {
		slash = "/" + slash
	}
	rawQuery := fmt.Sprintf("mode=ro&_pragma=busy_timeout(%d)&_pragma=query_only(ON)&_pragma=temp_store(MEMORY)&_pragma=cache_size(%d)&_pragma=trusted_schema(OFF)",
		sqliteReadBusyMs, sqliteReadCachePages)
	dsn := (&url.URL{Scheme: "file", Path: slash, RawQuery: rawQuery}).String()
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, fmt.Errorf("replay: open read-only sqlite %q: %w", clean, err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("replay: ping read-only sqlite %q: %w", clean, err)
	}
	_, _ = db.ExecContext(ctx, "PRAGMA query_only = ON")
	return db, nil
}

func tableExists(ctx context.Context, db *sql.DB, table string) (bool, error) {
	var exists int
	err := db.QueryRowContext(ctx, `SELECT 1 FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return exists == 1, nil
}

func tableColumns(ctx context.Context, db *sql.DB, table string) (map[string]bool, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf(`PRAGMA table_info(%s)`, table))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cols := make(map[string]bool)
	for rows.Next() {
		var (
			cid     int
			name    string
			colType string
			notNull int
			dflt    any
			pk      int
		)
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dflt, &pk); err != nil {
			return nil, err
		}
		cols[strings.ToLower(strings.TrimSpace(name))] = true
	}
	return cols, rows.Err()
}

func colExpr(cols map[string]bool, name, fallback string) string {
	if cols[strings.ToLower(name)] {
		return name
	}
	return fallback + " AS " + name
}

func querySQLRows(ctx context.Context, db *sql.DB, label, query string, scan func(*sql.Rows) error) error {
	rows, err := db.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("replay: query %s: %w", label, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return fmt.Errorf("replay: scan %s: %w", label, err)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("replay: iterate %s: %w", label, err)
	}
	return nil
}

func discoverSwarmDBPaths(cfg Config) ([]string, error) {
	seen := make(map[string]struct{})
	var paths []string
	addPath := func(p string) {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			return
		}
		clean := filepath.Clean(trimmed)
		if _, dup := seen[clean]; dup {
			return
		}
		seen[clean] = struct{}{}
		paths = append(paths, clean)
	}
	for _, p := range cfg.SwarmDBPaths {
		addPath(p)
	}
	if dir := strings.TrimSpace(cfg.SwarmsDir); dir != "" {
		info, err := os.Stat(dir)
		if err != nil {
			return nil, fmt.Errorf("replay: stat swarms_dir %q: %w", dir, err)
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("replay: swarms_dir %q is not a directory", dir)
		}
		err = filepath.WalkDir(dir, func(path string, d os.DirEntry, wErr error) error {
			if wErr != nil {
				return wErr
			}
			if d.IsDir() {
				return nil
			}
			base := strings.ToLower(d.Name())
			if base == "nexum.db" || strings.HasSuffix(base, ".db") {
				addPath(path)
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("replay: walk swarms_dir: %w", err)
		}
	}
	sort.Strings(paths)
	return paths, nil
}

// deriveMaxInputTimestamp deterministically computes the maximum timestamp present
// across all configured inputs when Config.Cutoff is omitted, avoiding time.Now().
func deriveMaxInputTimestamp(ctx context.Context, cfg Config) (time.Time, error) {
	var maxNs int64
	bumpNs := func(ns int64) {
		if ns > maxNs {
			maxNs = ns
		}
	}
	if lp := strings.TrimSpace(cfg.QuotaLedgerPath); lp != "" {
		recs, err := readQuotaLedgerRaw(lp)
		if err != nil {
			return time.Time{}, err
		}
		for _, rec := range recs {
			bumpNs(rec.Ts.UnixNano())
		}
	}
	if dp := strings.TrimSpace(cfg.DecisionsDBPath); dp != "" {
		db, err := openSQLiteReadOnly(ctx, dp)
		if err != nil {
			return time.Time{}, err
		}
		defer func() { _ = db.Close() }()
		for _, tc := range []struct{ table, col string }{
			{"jev_quota_cycle_summaries", "cycle_end_ns"},
			{"jev_quota_cycle_summaries", "observed_rollover_ns"},
			{"jev_quota_cycle_summaries", "created_at_ns"},
			{"jev_quota_usage_segments", "ended_at_ns"},
			{"jev_quota_usage_segments", "created_at_ns"},
			{"jev_quota_burn_ticks", "ts_ns"},
			{"jev_quota_burn_ticks", "created_at_ns"},
			{"jev_quota_route_traces", "created_at_ns"},
			{"jev_quota_429_events", "created_at_ns"},
			{"jev_quota_overshoots", "created_at_ns"},
			{"jev_routing_events", "created_at_ns"},
			{"jev_experiment_assignments", "assigned_at_ns"},
			{"jev_experiment_trials", "created_at_ns"},
			{"jev_experiment_trials", "completed_at_ns"},
			{"jev_taper_trials", "created_at_ns"},
			{"jev_taper_trials", "completed_at_ns"},
			{"jev_observations", "created_at_ns"},
			{"jev_outcomes", "created_at_ns"},
		} {
			ok, _ := tableExists(ctx, db, tc.table)
			if !ok {
				continue
			}
			cols, _ := tableColumns(ctx, db, tc.table)
			if !cols[tc.col] {
				continue
			}
			var v sql.NullInt64
			if err := db.QueryRowContext(ctx, fmt.Sprintf(`SELECT MAX(%s) FROM %s`, tc.col, tc.table)).Scan(&v); err == nil && v.Valid {
				bumpNs(v.Int64)
			}
		}
	}
	swarmPaths, err := discoverSwarmDBPaths(cfg)
	if err != nil {
		return time.Time{}, err
	}
	for _, sp := range swarmPaths {
		db, err := openSQLiteReadOnly(ctx, sp)
		if err != nil {
			return time.Time{}, err
		}
		if ok, _ := tableExists(ctx, db, "swarm_members"); ok {
			_ = querySQLRows(ctx, db, "swarm_members_ts", `SELECT member_json FROM swarm_members`, func(rows *sql.Rows) error {
				var raw []byte
				if err := rows.Scan(&raw); err == nil {
					var mem model.MemberRecord
					if json.Unmarshal(raw, &mem) == nil && !mem.CreatedAt.IsZero() {
						bumpNs(mem.CreatedAt.UTC().UnixNano())
					}
				}
				return nil
			})
		}
		if ok, _ := tableExists(ctx, db, "swarm_tasks"); ok {
			_ = querySQLRows(ctx, db, "swarm_tasks_ts", `SELECT task_json FROM swarm_tasks`, func(rows *sql.Rows) error {
				var raw []byte
				if err := rows.Scan(&raw); err == nil {
					var tr model.TaskRecord
					if json.Unmarshal(raw, &tr) == nil {
						if !tr.CreatedAt.IsZero() {
							bumpNs(tr.CreatedAt.UTC().UnixNano())
						}
						if tr.ReportedAt != nil && !tr.ReportedAt.IsZero() {
							bumpNs(tr.ReportedAt.UTC().UnixNano())
						}
						if !tr.UpdatedAt.IsZero() {
							bumpNs(tr.UpdatedAt.UTC().UnixNano())
						}
					}
				}
				return nil
			})
		}
		_ = db.Close()
	}
	if maxNs <= 0 {
		return time.Unix(0, 0).UTC(), nil
	}
	return time.Unix(0, maxNs).UTC(), nil
}

// --- Input loaders ---

func readQuotaLedgerRaw(path string) ([]parsedLedgerRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("replay: open quota ledger %q: %w", path, err)
	}
	defer func() { _ = f.Close() }()

	var out []parsedLedgerRecord
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
	lineNum := 0
	for sc.Scan() {
		lineNum++
		raw := strings.TrimSpace(sc.Text())
		if raw == "" {
			continue
		}
		var ln quotaLedgerLine
		if err := json.Unmarshal([]byte(raw), &ln); err != nil {
			return nil, fmt.Errorf("replay: parse quota ledger line %d: %w", lineNum, err)
		}
		ts := parseLedgerTimestamp(ln.TsUTC, ln.TsEpoch)
		if ts.IsZero() {
			continue
		}
		out = append(out, parsedLedgerRecord{
			Buckets: ln.Buckets,
			Ts:      ts.UTC(),
			Host:    strings.TrimSpace(ln.Host),
			Source:  strings.TrimSpace(ln.Source),
			LineNum: lineNum,
		})
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("replay: scan quota ledger %q: %w", path, err)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Ts.Equal(out[j].Ts) {
			return out[i].Ts.Before(out[j].Ts)
		}
		if out[i].Host != out[j].Host {
			return out[i].Host < out[j].Host
		}
		if out[i].Source != out[j].Source {
			return out[i].Source < out[j].Source
		}
		return out[i].LineNum < out[j].LineNum
	})
	return out, nil
}

func parseLedgerTimestamp(tsUTC string, tsEpoch int64) time.Time {
	if s := strings.TrimSpace(tsUTC); s != "" {
		for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05Z"} {
			if t, err := time.Parse(layout, s); err == nil {
				return t.UTC()
			}
		}
	}
	if tsEpoch > 0 {
		if tsEpoch > 1e15 {
			return time.Unix(0, tsEpoch).UTC()
		}
		if tsEpoch > 1e12 {
			return time.UnixMilli(tsEpoch).UTC()
		}
		return time.Unix(tsEpoch, 0).UTC()
	}
	return time.Time{}
}

func loadReplayData(ctx context.Context, cfg Config, cutoffUTC time.Time, cutoffNs int64) (*replayData, error) {
	d := &replayData{
		JevOutcomes:    make(map[string]replayJevOutcome),
		Excluded:       make(map[string]int),
		RowCounts:      make(map[string]int),
		FutureTaskDone: make(map[string]bool),
	}

	if lp := strings.TrimSpace(cfg.QuotaLedgerPath); lp != "" {
		raw, err := readQuotaLedgerRaw(lp)
		if err != nil {
			return nil, err
		}
		d.LedgerLoaded = true
		for _, rec := range raw {
			if rec.Ts.After(cutoffUTC) {
				d.Excluded["quota_ledger"]++
				continue
			}
			d.Ledger = append(d.Ledger, rec)
		}
		d.RowCounts["quota_ledger"] = len(d.Ledger)
	}

	if dp := strings.TrimSpace(cfg.DecisionsDBPath); dp != "" {
		db, err := openSQLiteReadOnly(ctx, dp)
		if err != nil {
			return nil, err
		}
		defer func() { _ = db.Close() }()
		d.DecisionsLoaded = true
		if err := loadDecisionsTables(ctx, db, cutoffUTC, cutoffNs, d); err != nil {
			return nil, err
		}
	}

	swarmPaths, err := discoverSwarmDBPaths(cfg)
	if err != nil {
		return nil, err
	}
	d.SwarmDBPaths = swarmPaths
	for _, sp := range swarmPaths {
		db, err := openSQLiteReadOnly(ctx, sp)
		if err != nil {
			return nil, err
		}
		if err := loadSwarmDB(ctx, db, cutoffUTC, cutoffNs, d); err != nil {
			_ = db.Close()
			return nil, err
		}
		_ = db.Close()
		d.SwarmDBsLoaded++
	}
	d.RowCounts["swarm_tasks"] = len(d.SwarmTasks)
	d.RowCounts["swarm_members"] = d.SwarmMembers

	// Mask route trace outcomes whose underlying task or trial completed strictly after cutoff.
	maskedRouteOutcomes := 0
	for i := range d.RouteTraces {
		tr := &d.RouteTraces[i]
		if tr.SwarmID != "" && tr.TaskName != "" && d.FutureTaskDone[tr.SwarmID+":"+tr.TaskName] {
			if tr.OutcomeStatus != "" || tr.FirstCallModel != "" || tr.FirstCallBucket != "" {
				tr.OutcomeStatus = ""
				tr.FirstCallModel = ""
				tr.FirstCallBucket = ""
				maskedRouteOutcomes++
			}
		}
	}
	if maskedRouteOutcomes > 0 {
		d.MaskedFields = append(d.MaskedFields, UnknownFieldMask{
			Domain:       "route_traces",
			Field:        "outcome_status",
			Reason:       "outcome_completed_after_cutoff",
			MissingCount: maskedRouteOutcomes,
			TotalCount:   len(d.RouteTraces),
			MissingPct:   pctOf(maskedRouteOutcomes, len(d.RouteTraces)),
		})
	}
	return d, nil
}

func loadDecisionsTables(ctx context.Context, db *sql.DB, cutoffUTC time.Time, cutoffNs int64, d *replayData) error {
	checkTable := func(name string) (bool, map[string]bool, error) {
		ok, err := tableExists(ctx, db, name)
		if err != nil {
			return false, nil, err
		}
		if !ok {
			d.MissingTables = append(d.MissingTables, name)
			return false, nil, nil
		}
		cols, err := tableColumns(ctx, db, name)
		return true, cols, err
	}

	// 1. jev_quota_cycle_summaries
	if ok, cols, err := checkTable("jev_quota_cycle_summaries"); err != nil {
		return err
	} else if ok {
		q := fmt.Sprintf(`SELECT id, bucket_id, family, %s, cycle_start_ns, cycle_end_ns, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
			expired_unused_pct, reset_to_pct, minutes_at_or_below_soft, minutes_frozen, peak_5m_burn_pct, peak_1h_burn_pct,
			time_to_first_floor_hr, pace_area_error, sample_count, created_at_ns
			FROM jev_quota_cycle_summaries ORDER BY bucket_id ASC, cycle_end_ns ASC, id ASC`,
			colExpr(cols, "scope_key", "''"),
			colExpr(cols, "prev_reset_at_ns", "0"),
			colExpr(cols, "observed_rollover_ns", "0"),
			colExpr(cols, "evidence_source", "''"),
			colExpr(cols, "confidence", "''"),
			colExpr(cols, "unit", "''"),
			colExpr(cols, "capacity", "0"),
			colExpr(cols, "coverage_pct", "0"),
			colExpr(cols, "sample_age_sec", "0"),
			colExpr(cols, "epoch_key", "''"),
			colExpr(cols, "skipped_epochs", "0"),
		)
		missingAnchor := 0
		if err := querySQLRows(ctx, db, "jev_quota_cycle_summaries", q, func(rows *sql.Rows) error {
			var cs decisions.QuotaCycleSummary
			if err := rows.Scan(
				&cs.ID, &cs.BucketID, &cs.Family, &cs.ScopeKey, &cs.CycleStartNs, &cs.CycleEndNs,
				&cs.PrevResetAtNs, &cs.ObservedRolloverNs, &cs.EvidenceSource, &cs.Confidence,
				&cs.Unit, &cs.Capacity, &cs.CoveragePct, &cs.SampleAgeSec, &cs.EpochKey, &cs.SkippedEpochs,
				&cs.ExpiredUnusedPct, &cs.ResetToPct, &cs.MinutesAtOrBelowSoft, &cs.MinutesFrozen,
				&cs.Peak5mBurnPct, &cs.Peak1hBurnPct, &cs.TimeToFirstFloorHr, &cs.PaceAreaError,
				&cs.SampleCount, &cs.CreatedAtNs,
			); err != nil {
				return err
			}
			if cs.CreatedAtNs > cutoffNs || cs.CycleEndNs > cutoffNs || (cs.ObservedRolloverNs > 0 && cs.ObservedRolloverNs > cutoffNs) {
				d.Excluded["jev_quota_cycle_summaries"]++
				return nil
			}
			if cs.PrevResetAtNs <= 0 {
				missingAnchor++
			}
			d.CycleSummaries = append(d.CycleSummaries, cs)
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_quota_cycle_summaries"] = len(d.CycleSummaries)
		if missingAnchor > 0 {
			d.MaskedFields = append(d.MaskedFields, UnknownFieldMask{
				Domain: "quota_cycles", Field: "prev_reset_at_ns", Reason: "legacy_pre_phase1_schema",
				MissingCount: missingAnchor, TotalCount: len(d.CycleSummaries), MissingPct: pctOf(missingAnchor, len(d.CycleSummaries)),
			})
		}
	}

	// 2. jev_quota_usage_segments
	if ok, _, err := checkTable("jev_quota_usage_segments"); err != nil {
		return err
	} else if ok {
		const q = `SELECT id, segment_id, schema_version, scope_key, swarm_id, task_name, member_name,
			role_group, conv_id, usage_epoch, attempt_gen, model_enum, model_label, bucket_id, unit,
			started_at_ns, ended_at_ns, close_reason, input_tokens, output_tokens, cache_read_tokens,
			model_calls, calls_valid, wtu_weight, wtu_est, wtu_valid, crosses_reset, invalidity_reason, created_at_ns
			FROM jev_quota_usage_segments ORDER BY bucket_id ASC, ended_at_ns ASC, segment_id ASC`
		if err := querySQLRows(ctx, db, "jev_quota_usage_segments", q, func(rows *sql.Rows) error {
			var (
				seg                           decisions.UsageSegment
				attemptGen, inTok, outTok, cr int64
				callsV, wtuV, crossR          int
			)
			if err := rows.Scan(
				&seg.ID, &seg.SegmentID, &seg.SchemaVersion, &seg.ScopeKey, &seg.SwarmID, &seg.TaskName, &seg.MemberName,
				&seg.RoleGroup, &seg.ConvID, &seg.UsageEpoch, &attemptGen, &seg.ModelEnum, &seg.ModelLabel, &seg.BucketID, &seg.Unit,
				&seg.StartedAtNs, &seg.EndedAtNs, &seg.CloseReason, &inTok, &outTok, &cr,
				&seg.ModelCalls, &callsV, &seg.WTUWeight, &seg.WTUEst, &wtuV, &crossR, &seg.InvalidityReason, &seg.CreatedAtNs,
			); err != nil {
				return err
			}
			seg.AttemptGen, seg.InputTokens, seg.OutputTokens, seg.CacheReadTokens = uint64(attemptGen), uint64(inTok), uint64(outTok), uint64(cr)
			seg.CallsValid, seg.WTUValid, seg.CrossesReset = callsV != 0, wtuV != 0, crossR != 0
			if seg.CreatedAtNs > cutoffNs || seg.EndedAtNs > cutoffNs || (seg.StartedAtNs > 0 && seg.StartedAtNs > cutoffNs) {
				d.Excluded["jev_quota_usage_segments"]++
				return nil
			}
			d.UsageSegments = append(d.UsageSegments, seg)
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_quota_usage_segments"] = len(d.UsageSegments)
	}

	// 3. jev_quota_burn_ticks
	if ok, cols, err := checkTable("jev_quota_burn_ticks"); err != nil {
		return err
	} else if ok {
		q := fmt.Sprintf(`SELECT id, bucket_id, ts_ns, remaining_pct, total_delta_pct, total_delta_wtu_est,
			nectere_worker_wtu_delta, nectere_verifier_wtu_delta, nectere_coordinator_wtu_delta, unattributed_external_delta,
			%s, %s, %s, %s, %s, %s, %s, active_workers, active_verifiers, active_coordinators, created_at_ns
			FROM jev_quota_burn_ticks ORDER BY bucket_id ASC, ts_ns ASC, id ASC`,
			colExpr(cols, "unit", "''"), colExpr(cols, "known_local_delta", "0"), colExpr(cols, "signed_residual", "0"),
			colExpr(cols, "pending_members", "0"), colExpr(cols, "executing_members", "0"),
			colExpr(cols, "invalidity_reason", "''"), colExpr(cols, "coverage_pct", "0"),
		)
		missingUnit := 0
		if err := querySQLRows(ctx, db, "jev_quota_burn_ticks", q, func(rows *sql.Rows) error {
			var bt decisions.QuotaBurnTick
			if err := rows.Scan(
				&bt.ID, &bt.BucketID, &bt.TsNs, &bt.RemainingPct, &bt.TotalDeltaPct, &bt.TotalDeltaWTUEst,
				&bt.NectereWorkerWTUDelta, &bt.NectereVerifierWTUDelta, &bt.NectereCoordinatorWTUDelta, &bt.UnattributedExternalDelta,
				&bt.Unit, &bt.KnownLocalDelta, &bt.SignedResidual, &bt.PendingMembers, &bt.ExecutingMembers,
				&bt.InvalidityReason, &bt.CoveragePct, &bt.ActiveWorkers, &bt.ActiveVerifiers, &bt.ActiveCoordinators, &bt.CreatedAtNs,
			); err != nil {
				return err
			}
			if bt.CreatedAtNs > cutoffNs || bt.TsNs > cutoffNs {
				d.Excluded["jev_quota_burn_ticks"]++
				return nil
			}
			if strings.TrimSpace(bt.Unit) == "" {
				missingUnit++
			}
			d.BurnTicks = append(d.BurnTicks, bt)
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_quota_burn_ticks"] = len(d.BurnTicks)
		if missingUnit > 0 {
			d.MaskedFields = append(d.MaskedFields, UnknownFieldMask{
				Domain: "burn_ticks", Field: "unit", Reason: "legacy_pre_phase1_schema",
				MissingCount: missingUnit, TotalCount: len(d.BurnTicks), MissingPct: pctOf(missingUnit, len(d.BurnTicks)),
			})
		}
	}

	// 4. jev_quota_route_traces
	if ok, _, err := checkTable("jev_quota_route_traces"); err != nil {
		return err
	} else if ok {
		const q = `SELECT id, decision_id, swarm_id, task_name, member_name, entry_point, provisional, role,
			declared_cost_tier, effective_cost_tier, member_rank, read_only, owned_paths_count, distinct_pkgs, generation,
			worker_width, graph_difficulty_prior, pre_arbiter_profile, post_arbiter_profile, post_rule_profile,
			effective_rank_floor, rank_floor_reason, current_model, baseline_model, baseline_bucket, baseline_operator,
			shadow_model, shadow_bucket, shadow_reason, shadow_differs, eligible_candidates_json, rejected_candidates_json,
			buckets_json, queue_ready, queue_blocked, queue_stalled, queue_ineligible, experiment_id, assigned_arm,
			flag_actually_read, runtime_rev, profile_sha256, schedule_sha256, specialist_ids, optimizer_seq,
			resolved_flags_json, first_call_model, first_call_bucket, outcome_status, created_at_ns
			FROM jev_quota_route_traces ORDER BY created_at_ns ASC, decision_id ASC`
		if err := querySQLRows(ctx, db, "jev_quota_route_traces", q, func(rows *sql.Rows) error {
			var (
				tr                        decisions.RouteTrace
				prov, ro, sDiff, flagRead int
				genInt, optSeqInt         int64
			)
			if err := rows.Scan(
				&tr.ID, &tr.DecisionID, &tr.SwarmID, &tr.TaskName, &tr.MemberName, &tr.EntryPoint, &prov, &tr.Role,
				&tr.DeclaredCostTier, &tr.EffectiveCostTier, &tr.MemberRank, &ro, &tr.OwnedPathsCount, &tr.DistinctPkgs, &genInt,
				&tr.WorkerWidth, &tr.GraphDifficultyPrior, &tr.PreArbiterProfile, &tr.PostArbiterProfile, &tr.PostRuleProfile,
				&tr.EffectiveRankFloor, &tr.RankFloorReason, &tr.CurrentModel, &tr.BaselineModel, &tr.BaselineBucket, &tr.BaselineOperator,
				&tr.ShadowModel, &tr.ShadowBucket, &tr.ShadowReason, &sDiff, &tr.EligibleCandidatesJSON, &tr.RejectedCandidatesJSON,
				&tr.BucketsJSON, &tr.QueueReady, &tr.QueueBlocked, &tr.QueueStalled, &tr.QueueIneligible, &tr.ExperimentID, &tr.AssignedArm,
				&flagRead, &tr.RuntimeRev, &tr.ProfileSHA256, &tr.ScheduleSHA256, &tr.SpecialistIDs, &optSeqInt,
				&tr.ResolvedFlagsJSON, &tr.FirstCallModel, &tr.FirstCallBucket, &tr.OutcomeStatus, &tr.CreatedAtNs,
			); err != nil {
				return err
			}
			tr.Provisional, tr.ReadOnly, tr.ShadowDiffers, tr.FlagActuallyRead = prov != 0, ro != 0, sDiff != 0, flagRead != 0
			tr.Generation, tr.OptimizerSeq = uint64(genInt), uint64(optSeqInt)
			if tr.CreatedAtNs > cutoffNs {
				d.Excluded["jev_quota_route_traces"]++
				return nil
			}
			d.RouteTraces = append(d.RouteTraces, tr)
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_quota_route_traces"] = len(d.RouteTraces)
	}

	// 5. jev_quota_429_events
	if ok, _, err := checkTable("jev_quota_429_events"); err != nil {
		return err
	} else if ok {
		const q = `SELECT id, bucket_id, family, bucket_pct, swarm_id, task_name, member_name, model_id, created_at_ns
			FROM jev_quota_429_events ORDER BY bucket_id ASC, created_at_ns ASC, id ASC`
		if err := querySQLRows(ctx, db, "jev_quota_429_events", q, func(rows *sql.Rows) error {
			var ev decisions.Quota429Event
			if err := rows.Scan(&ev.ID, &ev.BucketID, &ev.Family, &ev.BucketPct, &ev.SwarmID, &ev.TaskName, &ev.MemberName, &ev.ModelID, &ev.CreatedAtNs); err != nil {
				return err
			}
			if ev.CreatedAtNs > cutoffNs {
				d.Excluded["jev_quota_429_events"]++
				return nil
			}
			d.Events429 = append(d.Events429, ev)
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_quota_429_events"] = len(d.Events429)
	}

	// 6. jev_quota_overshoots
	if ok, _, err := checkTable("jev_quota_overshoots"); err != nil {
		return err
	} else if ok {
		const q = `SELECT id, bucket_id, family, bucket_pct, freeze_floor_pct, origin, stale_poll_age_sec,
			swarm_id, task_name, member_name, model_id, wtu_est, created_at_ns
			FROM jev_quota_overshoots ORDER BY bucket_id ASC, created_at_ns ASC, id ASC`
		if err := querySQLRows(ctx, db, "jev_quota_overshoots", q, func(rows *sql.Rows) error {
			var ov decisions.QuotaOvershoot
			if err := rows.Scan(&ov.ID, &ov.BucketID, &ov.Family, &ov.BucketPct, &ov.FreezeFloorPct, &ov.Origin,
				&ov.StalePollAgeSec, &ov.SwarmID, &ov.TaskName, &ov.MemberName, &ov.ModelID, &ov.WTUEst, &ov.CreatedAtNs); err != nil {
				return err
			}
			if ov.CreatedAtNs > cutoffNs {
				d.Excluded["jev_quota_overshoots"]++
				return nil
			}
			d.Overshoots = append(d.Overshoots, ov)
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_quota_overshoots"] = len(d.Overshoots)
	}

	// 7. jev_routing_events
	if ok, _, err := checkTable("jev_routing_events"); err != nil {
		return err
	} else if ok {
		const q = `SELECT id, swarm_id, task_name, member_name, role, cost_tier, requested_model, chosen_model,
			bucket_id, bucket_pct, hours_to_reset, target_pace_pct, wtu_weight, wtu_avoided_est, reason, experiment_id, arm, created_at_ns
			FROM jev_routing_events ORDER BY created_at_ns ASC, id ASC`
		if err := querySQLRows(ctx, db, "jev_routing_events", q, func(rows *sql.Rows) error {
			var ev decisions.RoutingEvent
			if err := rows.Scan(&ev.ID, &ev.SwarmID, &ev.TaskName, &ev.MemberName, &ev.Role, &ev.CostTier,
				&ev.RequestedModel, &ev.ChosenModel, &ev.BucketID, &ev.BucketPct, &ev.HoursToReset,
				&ev.TargetPacePct, &ev.WTUWeight, &ev.WTUAvoidedEst, &ev.Reason, &ev.ExperimentID, &ev.Arm, &ev.CreatedAtNs); err != nil {
				return err
			}
			if ev.CreatedAtNs > cutoffNs {
				d.Excluded["jev_routing_events"]++
				return nil
			}
			d.RoutingEvents = append(d.RoutingEvents, ev)
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_routing_events"] = len(d.RoutingEvents)
	}

	// 8. jev_experiment_assignments
	if ok, _, err := checkTable("jev_experiment_assignments"); err != nil {
		return err
	} else if ok {
		const q = `SELECT experiment_id, unit_key, arm, assigned_at_ns FROM jev_experiment_assignments ORDER BY experiment_id ASC, unit_key ASC`
		if err := querySQLRows(ctx, db, "jev_experiment_assignments", q, func(rows *sql.Rows) error {
			var a replayAssignment
			if err := rows.Scan(&a.ExperimentID, &a.UnitKey, &a.Arm, &a.AssignedAtNs); err != nil {
				return err
			}
			if a.AssignedAtNs > cutoffNs {
				d.Excluded["jev_experiment_assignments"]++
				return nil
			}
			d.Assignments = append(d.Assignments, a)
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_experiment_assignments"] = len(d.Assignments)
	}

	// 9. jev_experiment_trials
	if ok, cols, err := checkTable("jev_experiment_trials"); err != nil {
		return err
	} else if ok {
		q := fmt.Sprintf(`SELECT trial_id, experiment_id, arm, swarm_id, task_name, %s, created_at_ns, completed_at_ns
			FROM jev_experiment_trials ORDER BY experiment_id ASC, created_at_ns ASC, trial_id ASC`,
			colExpr(cols, "bucket_id", "''"))
		if err := querySQLRows(ctx, db, "jev_experiment_trials", q, func(rows *sql.Rows) error {
			var et replayExpTrial
			if err := rows.Scan(&et.TrialID, &et.ExperimentID, &et.Arm, &et.SwarmID, &et.TaskName, &et.BucketID, &et.CreatedAtNs, &et.CompletedAtNs); err != nil {
				return err
			}
			if et.CreatedAtNs > cutoffNs {
				d.Excluded["jev_experiment_trials"]++
				return nil
			}
			if et.CompletedAtNs > cutoffNs && et.SwarmID != "" && et.TaskName != "" {
				d.FutureTaskDone[et.SwarmID+":"+et.TaskName] = true
			}
			if et.CompletedAtNs > 0 && et.CompletedAtNs > cutoffNs {
				d.Excluded["jev_experiment_trials"]++
				return nil
			}
			d.ExpTrials = append(d.ExpTrials, et)
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_experiment_trials"] = len(d.ExpTrials)
	}

	// 10. jev_taper_trials
	if ok, cols, err := checkTable("jev_taper_trials"); err != nil {
		return err
	} else if ok {
		q := fmt.Sprintf(`SELECT trial_id, experiment_id, category, checkpoint_group, arm, swarm_id, task_name, mode, strategy,
			start_profile, initial_model, final_model, start_decision_id, outcome_status, notes, switches_json,
			cost_estimate_usd, interrupt_overhead_ms, duration_ms, total_tokens, input_tokens, output_tokens,
			thinking_tokens, total_model_calls, heavy_model_calls, light_model_calls, switch_count, shadow_switch_count,
			escalation_count, generation, dissent_count, rework_count, graph_difficulty_prior, initial_difficulty,
			accepted, gen1_accepted, %s, started_at_ns, completed_at_ns, created_at_ns
			FROM jev_taper_trials ORDER BY created_at_ns ASC, trial_id ASC`,
			colExpr(cols, "cost_valid", "NULL"))
		nilCostValidCount := 0
		if err := querySQLRows(ctx, db, "jev_taper_trials", q, func(rows *sql.Rows) error {
			var (
				tr                       decisions.TaperTrial
				swJSON                   string
				accInt, gen1Int          int
				costValidNull            sql.NullInt64
				startNs, compNs, creatNs int64
			)
			if err := rows.Scan(
				&tr.TrialID, &tr.ExperimentID, &tr.Category, &tr.CheckpointGroup, &tr.Arm, &tr.SwarmID, &tr.TaskName,
				&tr.Mode, &tr.Strategy, &tr.StartProfile, &tr.InitialModel, &tr.FinalModel, &tr.StartDecisionID,
				&tr.OutcomeStatus, &tr.Notes, &swJSON, &tr.CostEstimateUSD, &tr.InterruptOverheadMs, &tr.DurationMs,
				&tr.TotalTokens, &tr.InputTokens, &tr.OutputTokens, &tr.ThinkingTokens, &tr.TotalModelCalls,
				&tr.HeavyModelCalls, &tr.LightModelCalls, &tr.SwitchCount, &tr.ShadowSwitchCount, &tr.EscalationCount,
				&tr.Generation, &tr.DissentCount, &tr.ReworkCount, &tr.GraphDifficultyPrior, &tr.InitialDifficulty,
				&accInt, &gen1Int, &costValidNull, &startNs, &compNs, &creatNs,
			); err != nil {
				return err
			}
			tr.Accepted, tr.Gen1Accepted = accInt != 0, gen1Int != 0
			if costValidNull.Valid {
				v := costValidNull.Int64 != 0
				tr.CostValid = &v
			} else {
				nilCostValidCount++
			}
			if startNs > 0 {
				tr.StartedAt = time.Unix(0, startNs).UTC()
			}
			if compNs > 0 {
				tr.CompletedAt = time.Unix(0, compNs).UTC()
			}
			if creatNs > 0 {
				tr.CreatedAt = time.Unix(0, creatNs).UTC()
			}
			if strings.TrimSpace(swJSON) != "" {
				_ = json.Unmarshal([]byte(swJSON), &tr.Switches)
			}
			if creatNs > cutoffNs || (startNs > 0 && startNs > cutoffNs) {
				d.Excluded["jev_taper_trials"]++
				return nil
			}
			if compNs > cutoffNs && tr.SwarmID != "" && tr.TaskName != "" {
				d.FutureTaskDone[tr.SwarmID+":"+tr.TaskName] = true
			}
			hasFutureSwitch := false
			if len(tr.Switches) > 0 {
				kept := make([]decisions.TaperSwitchEvent, 0, len(tr.Switches))
				for _, sw := range tr.Switches {
					if !sw.At.IsZero() && sw.At.UTC().After(cutoffUTC) {
						d.Excluded["jev_taper_trial_switches"]++
						hasFutureSwitch = true
						continue
					}
					kept = append(kept, sw)
				}
				tr.Switches = kept
			}
			if compNs > cutoffNs || (compNs == 0 && hasFutureSwitch) {
				if tr.SwarmID != "" && tr.TaskName != "" {
					d.FutureTaskDone[tr.SwarmID+":"+tr.TaskName] = true
				}
				d.CutoffMaskedTpr++
				tr.OutcomeStatus = "pending"
				tr.Accepted, tr.Gen1Accepted, tr.CostEstimateUSD, tr.CompletedAt = false, false, 0, time.Time{}
				tr.TotalModelCalls, tr.Switches = 0, nil
			}
			d.TaperTrials = append(d.TaperTrials, tr)
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_taper_trials"] = len(d.TaperTrials)
		if d.CutoffMaskedTpr > 0 {
			d.MaskedFields = append(d.MaskedFields, UnknownFieldMask{
				Domain: "taper_trials", Field: "completed_outcome", Reason: "cutoff_in_flight",
				MissingCount: d.CutoffMaskedTpr, TotalCount: len(d.TaperTrials), MissingPct: pctOf(d.CutoffMaskedTpr, len(d.TaperTrials)),
			})
		}
		if nilCostValidCount > 0 && len(d.TaperTrials) > 0 {
			n := min(nilCostValidCount, len(d.TaperTrials))
			d.MaskedFields = append(d.MaskedFields, UnknownFieldMask{
				Domain: "taper_trials", Field: "cost_valid_explicit", Reason: "legacy_nullable_cost_valid",
				MissingCount: n, TotalCount: len(d.TaperTrials), MissingPct: pctOf(n, len(d.TaperTrials)),
			})
		}
	}

	// 11. jev_observations & jev_outcomes
	if ok, _, err := checkTable("jev_observations"); err != nil {
		return err
	} else if ok {
		const q = `SELECT decision_id, hook, blocked, created_at_ns FROM jev_observations ORDER BY created_at_ns ASC, decision_id ASC`
		if err := querySQLRows(ctx, db, "jev_observations", q, func(rows *sql.Rows) error {
			var o replayJevObs
			var blk int
			if err := rows.Scan(&o.DecisionID, &o.Hook, &blk, &o.CreatedAtNs); err != nil {
				return err
			}
			o.Blocked = blk != 0
			if o.CreatedAtNs > cutoffNs {
				d.Excluded["jev_observations"]++
				return nil
			}
			d.JevObservations = append(d.JevObservations, o)
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_observations"] = len(d.JevObservations)
	}
	if ok, _, err := checkTable("jev_outcomes"); err != nil {
		return err
	} else if ok {
		const q = `SELECT decision_id, actual_label, outcome_success, created_at_ns FROM jev_outcomes ORDER BY created_at_ns ASC, decision_id ASC`
		if err := querySQLRows(ctx, db, "jev_outcomes", q, func(rows *sql.Rows) error {
			var o replayJevOutcome
			var succ sql.NullInt64
			if err := rows.Scan(&o.DecisionID, &o.ActualLabel, &succ, &o.CreatedAtNs); err != nil {
				return err
			}
			if succ.Valid {
				o.HasSuccess, o.OutcomeSuccess = true, succ.Int64 != 0
			}
			if o.CreatedAtNs > cutoffNs {
				d.Excluded["jev_outcomes"]++
				return nil
			}
			d.JevOutcomes[o.DecisionID] = o
			return nil
		}); err != nil {
			return err
		}
		d.RowCounts["jev_outcomes"] = len(d.JevOutcomes)
	}

	return nil
}

func loadSwarmDB(ctx context.Context, db *sql.DB, cutoffUTC time.Time, cutoffNs int64, d *replayData) error {
	if ok, err := tableExists(ctx, db, "swarm_members"); err != nil {
		return err
	} else if ok {
		if err := querySQLRows(ctx, db, "swarm_members", `SELECT member_json FROM swarm_members ORDER BY swarm_id ASC, name ASC`, func(rows *sql.Rows) error {
			var raw []byte
			if err := rows.Scan(&raw); err != nil {
				return err
			}
			var mem model.MemberRecord
			if json.Unmarshal(raw, &mem) != nil {
				return nil
			}
			if !mem.CreatedAt.IsZero() && mem.CreatedAt.UTC().After(cutoffUTC) {
				d.Excluded["swarm_members"]++
				return nil
			}
			d.SwarmMembers++
			return nil
		}); err != nil {
			return err
		}
	}

	if ok, err := tableExists(ctx, db, "swarm_tasks"); err != nil {
		return err
	} else if ok {
		inFlightMasked, loadedTasks := 0, 0
		if err := querySQLRows(ctx, db, "swarm_tasks", `SELECT swarm_id, name, status, task_json FROM swarm_tasks ORDER BY swarm_id ASC, name ASC`, func(rows *sql.Rows) error {
			var swarmID, name, status string
			var raw []byte
			if err := rows.Scan(&swarmID, &name, &status, &raw); err != nil {
				return err
			}
			var tr model.TaskRecord
			if json.Unmarshal(raw, &tr) != nil {
				return nil
			}
			createdNs := int64(0)
			if !tr.CreatedAt.IsZero() {
				createdNs = tr.CreatedAt.UTC().UnixNano()
				if tr.CreatedAt.UTC().After(cutoffUTC) {
					d.Excluded["swarm_tasks"]++
					return nil
				}
			}
			loadedTasks++
			effStatus := nonEmpty(strings.TrimSpace(tr.Status), strings.TrimSpace(status))
			compNs := int64(0)
			inFlightCut := false
			if tr.ReportedAt != nil && !tr.ReportedAt.IsZero() {
				compNs = tr.ReportedAt.UTC().UnixNano()
				if tr.ReportedAt.UTC().After(cutoffUTC) {
					inFlightCut = true
					d.FutureTaskDone[swarmID+":"+name] = true
				}
			} else if isTerminalSwarmTaskStatus(effStatus) && !tr.UpdatedAt.IsZero() {
				compNs = tr.UpdatedAt.UTC().UnixNano()
				if tr.UpdatedAt.UTC().After(cutoffUTC) {
					inFlightCut = true
					d.FutureTaskDone[swarmID+":"+name] = true
				}
			}
			if inFlightCut {
				effStatus, compNs = "in_flight_at_cutoff", 0
				inFlightMasked++
			}
			d.SwarmTasks = append(d.SwarmTasks, replaySwarmTask{
				SwarmID: swarmID, TaskName: nonEmpty(tr.Name, name), Status: effStatus, CostTier: tr.CostTier,
				Generation: tr.Generation, CreatedAtNs: createdNs, CompletedAtNs: compNs, InFlightCut: inFlightCut, ReadOnly: tr.ReadOnly,
			})
			return nil
		}); err != nil {
			return err
		}
		if inFlightMasked > 0 {
			d.MaskedFields = append(d.MaskedFields, UnknownFieldMask{
				Domain: "swarm_tasks", Field: "terminal_status", Reason: "cutoff_in_flight",
				MissingCount: inFlightMasked, TotalCount: loadedTasks, MissingPct: pctOf(inFlightMasked, loadedTasks),
			})
		}
	}
	return nil
}

func isTerminalSwarmTaskStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "accepted", "rejected", "failed", "cancelled", "skipped", "bypassed", "superseded", "reported", "reviewed":
		return true
	default:
		return false
	}
}

// --- Per-window funnel construction ---

func canonicalReplayCycleEpochKey(scope string, cs decisions.QuotaCycleSummary) string {
	if ek := strings.TrimSpace(cs.EpochKey); ek != "" {
		return ek
	}
	bucket := strings.TrimSpace(cs.BucketID)
	if cs.PrevResetAtNs > 0 {
		return fmt.Sprintf("%s|%s|%d", scope, bucket, cs.PrevResetAtNs)
	}
	if cs.CycleStartNs > 0 || cs.CycleEndNs > 0 {
		return fmt.Sprintf("%s|%s|%d:%d", scope, bucket, cs.CycleStartNs, cs.CycleEndNs)
	}
	return fmt.Sprintf("%s|%s|0", scope, bucket)
}

func inferLedgerBucketFamily(bucketID, explicitFamily, label string) string {
	if fam := strings.ToLower(strings.TrimSpace(explicitFamily)); fam != "" {
		return fam
	}
	checkTokens := func(s string) string {
		tokens := strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
			return r == '-' || r == '_' || r == '/' || r == ':' || r == '.' || r == ' ' || r == '\t'
		})
		for _, tok := range tokens {
			if tok == "" {
				continue
			}
			if tok == "3p" || tok == "thirdparty" || placement.Is3PQuotaFamily(tok) || resources.Is3PFamily(tok) {
				return tok
			}
		}
		for _, tok := range tokens {
			if tok == "google" || tok == "gemini" || tok == "xai" || tok == "grok" {
				return tok
			}
		}
		return ""
	}
	if fam := checkTokens(bucketID); fam != "" {
		return fam
	}
	return checkTokens(label)
}

// ledgerFloorDefaults returns deterministic, env-independent Phase 1A soft and
// freeze floor percentages for a quota ledger bucket:
//   - 3P families: soft=4.0%, freeze=2.0%
//   - non-3P families: soft=0.0%, freeze=0.0%
func ledgerFloorDefaults(bucketID, explicitFamily, label string) (family string, softPct, freezePct float64) {
	family = inferLedgerBucketFamily(bucketID, explicitFamily, label)
	is3P := strings.EqualFold(family, "3p") ||
		strings.EqualFold(family, "thirdparty") ||
		placement.Is3PQuotaFamily(family) ||
		resources.Is3PFamily(family)
	noEnv := func(string) string { return "" }
	if is3P {
		hardFam := family
		if !placement.Is3PQuotaFamily(hardFam) {
			hardFam = "anthropic"
		}
		return nonEmpty(family, "3p"),
			resources.Default3PSoftQuotaFloorPct,
			placement.HardQuotaFloorPctForFamilyWithLookup(hardFam, noEnv)
	}
	return family,
		resources.DefaultNon3PSoftQuotaFloorPct,
		placement.HardQuotaFloorPctForFamilyWithLookup(family, noEnv)
}

func buildWindowFunnels(defaultScope string, d *replayData) ([]WindowFunnel, int) {
	byEpoch := make(map[string]int)
	seenDBEpochs := make(map[string]int)
	dupEpochs := 0
	var out []WindowFunnel

	// 1. Add cycle summaries from decisions SQLite.
	for _, cs := range d.CycleSummaries {
		scope := nonEmpty(strings.TrimSpace(cs.ScopeKey), nonEmpty(strings.TrimSpace(defaultScope), "local"))
		ek := canonicalReplayCycleEpochKey(scope, cs)
		seenDBEpochs[ek]++
		if seenDBEpochs[ek] > 1 {
			dupEpochs++
		}
		if _, exists := byEpoch[ek]; exists {
			continue
		}
		w := WindowFunnel{
			RouteTracesByEntry:   make(map[string]int),
			WindowKey:            fmt.Sprintf("db:%s:%d:%d", cs.BucketID, cs.CycleStartNs, cs.CycleEndNs),
			EpochKey:             ek,
			ScopeKey:             scope,
			BucketID:             cs.BucketID,
			Family:               cs.Family,
			Unit:                 strings.TrimSpace(cs.Unit),
			Source:               "decisions_db",
			EvidenceSource:       nonEmpty(strings.TrimSpace(cs.EvidenceSource), "legacy"),
			Confidence:           nonEmpty(strings.TrimSpace(cs.Confidence), "confirmed"),
			StartUTC:             formatNsUTC(cs.CycleStartNs),
			EndUTC:               formatNsUTC(cs.CycleEndNs),
			PrevResetAtUTC:       formatNsUTC(cs.PrevResetAtNs),
			ObservedRolloverUTC:  formatNsUTC(cs.ObservedRolloverNs),
			Capacity:             cs.Capacity,
			ExpiredUnusedPct:     cs.ExpiredUnusedPct,
			ResetToPct:           cs.ResetToPct,
			MinutesAtOrBelowSoft: cs.MinutesAtOrBelowSoft,
			MinutesFrozen:        cs.MinutesFrozen,
			Peak5mBurnPct:        cs.Peak5mBurnPct,
			Peak1hBurnPct:        cs.Peak1hBurnPct,
			SampleAgeSec:         cs.SampleAgeSec,
			CoveragePct:          cs.CoveragePct,
			StartNs:              cs.CycleStartNs,
			EndNs:                cs.CycleEndNs,
			SkippedEpochs:        cs.SkippedEpochs,
			SampleCount:          cs.SampleCount,
		}
		byEpoch[ek] = len(out)
		out = append(out, w)
	}

	// 2. Classify quota_ledger.jsonl windows via placement.ClassifyQuotaWindow.
	type ledgerKey struct {
		scope, bucket string
	}
	type ledgerSamplePoint struct {
		ts  time.Time
		pct float64
	}
	type ledgerAcc struct {
		anchor      placement.QuotaWindowAnchor
		points      []ledgerSamplePoint
		cycleStart  time.Time
		lastTs      time.Time
		family      string
		unit        string
		periodStr   string
		capacity    float64
		minSoft     float64
		minFrozen   float64
		peak5m      float64
		peak1h      float64
		sampleCount int
		lastPct     float64
	}
	accs := make(map[ledgerKey]*ledgerAcc)
	var accKeys []ledgerKey

	for _, rec := range d.Ledger {
		scope := nonEmpty(strings.TrimSpace(defaultScope), nonEmpty(rec.Host, "local"))
		bNames := make([]string, 0, len(rec.Buckets))
		for bid := range rec.Buckets {
			bNames = append(bNames, bid)
		}
		sort.Strings(bNames)
		for _, bid := range bNames {
			b := rec.Buckets[bid]
			k := ledgerKey{scope: scope, bucket: bid}
			acc := accs[k]
			if acc == nil {
				acc = &ledgerAcc{}
				accs[k] = acc
				accKeys = append(accKeys, k)
			}
			fam, softFloorPct, freezeFloorPct := ledgerFloorDefaults(bid, nonEmpty(b.Family, acc.family), b.Label)
			if fam != "" && acc.family == "" {
				acc.family = fam
			}
			resetAt := parseLedgerTimestamp(b.ResetTime, 0)
			periodHrs := placement.ResolveWindowHours(b.Period)
			period := time.Duration(periodHrs * float64(time.Hour))
			knownSample := b.Capacity > 0 || strings.TrimSpace(b.ResetTime) != "" || b.RemainingPct > 0 || b.UsedPct > 0 || b.UsedUnits > 0 || b.LiveModelCount > 0 || strings.TrimSpace(b.Unit) != "" || strings.TrimSpace(b.Label) != ""
			sample := placement.QuotaWindowSample{
				ResetAt:    resetAt,
				ObservedAt: rec.Ts,
				RemPct:     b.RemainingPct,
				Known:      knownSample,
				Expired:    !resetAt.IsZero() && !rec.Ts.Before(resetAt),
			}
			rollPending := false
			if acc.anchor.Known && knownSample {
				roll := placement.ClassifyQuotaWindow(scope, bid, acc.anchor, sample, period, rec.Ts)
				rollPending = roll.Pending
				if roll.Confirmed || roll.Provisional || roll.Partial {
					ek := roll.PreviousEpochKey
					if _, exists := byEpoch[ek]; !exists {
						startNs := acc.cycleStart.UnixNano()
						endNs := rec.Ts.UnixNano()
						if !roll.PrevResetAt.IsZero() && roll.PrevResetAt.UnixNano() >= startNs {
							endNs = roll.PrevResetAt.UnixNano()
						}
						ageSec := 0.0
						if !acc.lastTs.IsZero() && !roll.PrevResetAt.IsZero() && roll.PrevResetAt.After(acc.lastTs) {
							ageSec = roll.PrevResetAt.Sub(acc.lastTs).Seconds()
						}
						w := WindowFunnel{
							RouteTracesByEntry:   make(map[string]int),
							WindowKey:            fmt.Sprintf("ledger:%s:%d:%d", bid, startNs, endNs),
							EpochKey:             ek,
							ScopeKey:             scope,
							BucketID:             bid,
							Family:               acc.family,
							Unit:                 nonEmpty(strings.TrimSpace(b.Unit), acc.unit),
							Source:               "quota_ledger",
							EvidenceSource:       roll.EvidenceSource,
							Confidence:           roll.Confidence,
							StartUTC:             formatNsUTC(startNs),
							EndUTC:               formatNsUTC(endNs),
							PrevResetAtUTC:       formatNsUTC(roll.PrevResetAt.UnixNano()),
							ObservedRolloverUTC:  formatNsUTC(roll.ObservedRolloverAt.UnixNano()),
							Capacity:             max(b.Capacity, acc.capacity),
							ExpiredUnusedPct:     roll.ExpiredUnusedPct,
							ResetToPct:           roll.ResetToPct,
							MinutesAtOrBelowSoft: acc.minSoft,
							MinutesFrozen:        acc.minFrozen,
							Peak5mBurnPct:        acc.peak5m,
							Peak1hBurnPct:        acc.peak1h,
							SampleAgeSec:         ageSec,
							CoveragePct:          100.0,
							StartNs:              startNs,
							EndNs:                endNs,
							SkippedEpochs:        roll.SkippedEpochs,
							SampleCount:          acc.sampleCount,
						}
						byEpoch[ek] = len(out)
						out = append(out, w)
					}
					// Reset window accumulators for new epoch.
					acc.cycleStart = rec.Ts
					acc.points = acc.points[:0]
					acc.minSoft = 0
					acc.minFrozen = 0
					acc.peak5m = 0
					acc.peak1h = 0
					acc.sampleCount = 0
				} else if !acc.lastTs.IsZero() && rec.Ts.After(acc.lastTs) {
					dtMin := min(60.0, rec.Ts.Sub(acc.lastTs).Minutes())
					if acc.lastPct <= softFloorPct {
						acc.minSoft += dtMin
					}
					if acc.lastPct <= freezeFloorPct {
						acc.minFrozen += dtMin
					}
				}
			} else {
				acc.cycleStart = rec.Ts
			}

			acc.points = append(acc.points, ledgerSamplePoint{ts: rec.Ts, pct: b.RemainingPct})
			for _, pt := range acc.points {
				dt := rec.Ts.Sub(pt.ts)
				drop := pt.pct - b.RemainingPct
				if drop > 0 {
					if dt <= 5*time.Minute && drop > acc.peak5m {
						acc.peak5m = drop
					}
					if dt <= time.Hour && drop > acc.peak1h {
						acc.peak1h = drop
					}
				}
			}
			// Prune points older than 1h from sliding peak buffer.
			cutPt := 0
			for cutPt < len(acc.points) && rec.Ts.Sub(acc.points[cutPt].ts) > time.Hour {
				cutPt++
			}
			if cutPt > 0 {
				acc.points = acc.points[cutPt:]
			}

			acc.unit = nonEmpty(strings.TrimSpace(b.Unit), acc.unit)
			acc.periodStr = nonEmpty(strings.TrimSpace(b.Period), acc.periodStr)
			if b.Capacity > 0 {
				acc.capacity = b.Capacity
			}
			acc.lastTs = rec.Ts
			acc.lastPct = b.RemainingPct
			acc.sampleCount++
			if knownSample && !rollPending && !sample.Expired {
				acc.anchor = placement.QuotaWindowAnchor{
					ResetAt:    resetAt,
					ObservedAt: rec.Ts,
					RemPct:     b.RemainingPct,
					Known:      true,
				}
			}
		}
	}

	// Emit currently open in-progress ledger windows at cutoff.
	sort.Slice(accKeys, func(i, j int) bool {
		if accKeys[i].bucket != accKeys[j].bucket {
			return accKeys[i].bucket < accKeys[j].bucket
		}
		return accKeys[i].scope < accKeys[j].scope
	})
	for _, k := range accKeys {
		acc := accs[k]
		if acc == nil || acc.sampleCount == 0 {
			continue
		}
		startNs := acc.cycleStart.UnixNano()
		endNs := acc.lastTs.UnixNano()
		if endNs < startNs {
			endNs = startNs
		}
		ek := fmt.Sprintf("%s|%s|open:%d", k.scope, k.bucket, acc.anchor.ResetAt.UnixNano())
		if _, exists := byEpoch[ek]; exists {
			continue
		}
		w := WindowFunnel{
			RouteTracesByEntry:   make(map[string]int),
			WindowKey:            fmt.Sprintf("ledger-open:%s:%d:%d", k.bucket, startNs, endNs),
			EpochKey:             ek,
			ScopeKey:             k.scope,
			BucketID:             k.bucket,
			Family:               acc.family,
			Unit:                 acc.unit,
			Source:               "quota_ledger",
			EvidenceSource:       "in_progress",
			Confidence:           "in_progress",
			StartUTC:             formatNsUTC(startNs),
			EndUTC:               formatNsUTC(endNs),
			PrevResetAtUTC:       formatNsUTC(acc.anchor.ResetAt.UnixNano()),
			Capacity:             acc.capacity,
			ExpiredUnusedPct:     acc.lastPct,
			MinutesAtOrBelowSoft: acc.minSoft,
			MinutesFrozen:        acc.minFrozen,
			Peak5mBurnPct:        acc.peak5m,
			Peak1hBurnPct:        acc.peak1h,
			CoveragePct:          100.0,
			StartNs:              startNs,
			EndNs:                endNs,
			SampleCount:          acc.sampleCount,
		}
		byEpoch[ek] = len(out)
		out = append(out, w)
	}

	// Sort windows deterministically.
	sort.Slice(out, func(i, j int) bool {
		if out[i].BucketID != out[j].BucketID {
			return out[i].BucketID < out[j].BucketID
		}
		if out[i].StartNs != out[j].StartNs {
			return out[i].StartNs < out[j].StartNs
		}
		if out[i].EndNs != out[j].EndNs {
			return out[i].EndNs < out[j].EndNs
		}
		return out[i].EpochKey < out[j].EpochKey
	})

	// 3. Populate per-window funnel counts.
	// Use half-open [StartNs, EndNs) for closed windows to prevent double-counting
	// events on exact epoch boundaries; open in_progress windows use closed [StartNs, EndNs].
	inWindow := func(w *WindowFunnel, bucket string, tsNs int64) bool {
		if bucket != "" && w.BucketID != "" && !strings.EqualFold(bucket, w.BucketID) {
			return false
		}
		if w.StartNs > 0 && tsNs < w.StartNs {
			return false
		}
		if w.EndNs > 0 {
			if w.Confidence == "in_progress" || w.StartNs == w.EndNs {
				if tsNs > w.EndNs {
					return false
				}
			} else if tsNs >= w.EndNs {
				return false
			}
		}
		return true
	}
	for i := range out {
		w := &out[i]
		for _, tr := range d.RouteTraces {
			if !inWindow(w, tr.BaselineBucket, tr.CreatedAtNs) {
				continue
			}
			w.RouteTracesTotal++
			if tr.Provisional {
				w.RouteTracesProv++
			}
			if isCompleteRouteTrace(tr) {
				w.RouteTracesComplete++
			}
			if tr.ShadowDiffers {
				w.ShadowDiffCount++
			}
			ep := nonEmpty(strings.TrimSpace(tr.EntryPoint), "unknown")
			w.RouteTracesByEntry[ep]++
		}
		for _, ev := range d.RoutingEvents {
			if !inWindow(w, ev.BucketID, ev.CreatedAtNs) {
				continue
			}
			w.RoutingEventsTotal++
			if ev.Reason == "pace_shed" {
				w.PaceShedCount++
			}
			if ev.Reason == "flash_precheck_caught" {
				w.FlashPrecheckCaught++
			}
		}
		for _, ov := range d.Overshoots {
			if inWindow(w, ov.BucketID, ov.CreatedAtNs) {
				w.OvershootCount++
			}
		}
		for _, e429 := range d.Events429 {
			if inWindow(w, e429.BucketID, e429.CreatedAtNs) {
				w.Event429Count++
			}
		}
		for _, seg := range d.UsageSegments {
			ts := seg.EndedAtNs
			if ts <= 0 {
				ts = seg.CreatedAtNs
			}
			if !inWindow(w, seg.BucketID, ts) {
				continue
			}
			if seg.InvalidityReason == "" && ((strings.EqualFold(seg.Unit, "calls") && seg.CallsValid) || (strings.EqualFold(seg.Unit, "WTU") && seg.WTUValid)) {
				w.UsageSegmentsValid++
			} else {
				w.UsageSegmentsInvalid++
			}
		}
		for _, a := range d.Assignments {
			if inWindow(w, "", a.AssignedAtNs) {
				w.ExperimentAssigns++
			}
		}
		for _, et := range d.ExpTrials {
			if inWindow(w, et.BucketID, et.CreatedAtNs) {
				w.ExperimentTrials++
			}
		}
		for _, tt := range d.TaperTrials {
			ts := tt.CreatedAt.UnixNano()
			if ts > 0 && inWindow(w, "", ts) {
				w.TaperTrials++
			}
		}
		for _, st := range d.SwarmTasks {
			if st.CreatedAtNs > 0 && inWindow(w, "", st.CreatedAtNs) {
				w.SwarmTasksCreated++
				switch strings.ToLower(st.Status) {
				case "accepted":
					w.SwarmTasksAccepted++
				case "rejected", "failed":
					w.SwarmTasksRejected++
				}
			}
		}
		if len(w.RouteTracesByEntry) == 0 {
			w.RouteTracesByEntry = nil
		}
	}

	return out, dupEpochs
}

// --- Native-unit usage & residual accounting ---

func buildNativeUnitUsage(d *replayData) ([]NativeUnitUsageSummary, int) {
	type buKey struct {
		bucket, unit string
	}
	type acc struct {
		sum    NativeUnitUsageSummary
		roles  map[string]*RoleGroupNativeUsage
		covSum float64
		covMin float64
		hasCov bool
	}
	accs := make(map[buKey]*acc)
	bucketUnits := make(map[string]map[string]struct{})
	getAcc := func(bucket, unit string) *acc {
		b := nonEmpty(strings.TrimSpace(bucket), "unknown")
		u := normalizeUnit(unit)
		if u != "unknown" {
			if bucketUnits[b] == nil {
				bucketUnits[b] = make(map[string]struct{})
			}
			bucketUnits[b][u] = struct{}{}
		}
		k := buKey{bucket: b, unit: u}
		if a := accs[k]; a != nil {
			return a
		}
		a := &acc{
			sum: NativeUnitUsageSummary{
				BucketID:        b,
				Unit:            u,
				InvalidByReason: make(map[string]int),
			},
			roles: make(map[string]*RoleGroupNativeUsage),
		}
		accs[k] = a
		return a
	}

	for _, seg := range d.UsageSegments {
		a := getAcc(seg.BucketID, seg.Unit)
		if seg.CrossesReset {
			a.sum.CrossesResetSegments++
		}
		isCalls := strings.EqualFold(a.sum.Unit, "calls")
		isWTU := strings.EqualFold(a.sum.Unit, "WTU")
		valid := seg.InvalidityReason == "" && ((isCalls && seg.CallsValid) || (isWTU && seg.WTUValid))
		if !valid {
			a.sum.InvalidSegments++
			reason := nonEmpty(strings.TrimSpace(seg.InvalidityReason), "unit_counter_invalid")
			a.sum.InvalidByReason[reason]++
			continue
		}
		a.sum.ValidSegments++
		a.sum.TotalInputTokens += seg.InputTokens
		a.sum.TotalOutputTokens += seg.OutputTokens
		a.sum.TotalCacheReadTokens += seg.CacheReadTokens
		if isCalls {
			a.sum.TotalModelCalls += seg.ModelCalls
		}
		if isWTU {
			a.sum.TotalWTUEst += seg.WTUEst
		}
		rg := nonEmpty(strings.TrimSpace(seg.RoleGroup), "unknown")
		r := a.roles[rg]
		if r == nil {
			r = &RoleGroupNativeUsage{RoleGroup: rg}
			a.roles[rg] = r
		}
		r.Segments++
		r.InputTokens += seg.InputTokens
		r.OutputTokens += seg.OutputTokens
		if isCalls {
			r.ModelCalls += seg.ModelCalls
			r.NativeUnits += float64(seg.ModelCalls)
		} else if isWTU {
			r.WTUEst += seg.WTUEst
			r.NativeUnits += seg.WTUEst
		}
	}

	for _, bt := range d.BurnTicks {
		a := getAcc(bt.BucketID, bt.Unit)
		a.sum.TickCount++
		if strings.TrimSpace(bt.InvalidityReason) != "" {
			a.sum.InvalidTicks++
			continue
		}
		a.sum.ValidTicks++
		a.sum.SumKnownLocalDelta += bt.KnownLocalDelta
		a.sum.SumSignedResidual += bt.SignedResidual
		a.sum.SumAbsResidual += math.Abs(bt.SignedResidual)
		obsDelta := bt.KnownLocalDelta + bt.SignedResidual
		if obsDelta == 0 && bt.TotalDeltaWTUEst > 0 {
			obsDelta = bt.TotalDeltaWTUEst
		}
		a.sum.ObservedNativeDelta += math.Abs(obsDelta)
		a.covSum += bt.CoveragePct
		if !a.hasCov || bt.CoveragePct < a.covMin {
			a.covMin = bt.CoveragePct
			a.hasCov = true
		}
	}

	unitMismatches := 0
	for _, units := range bucketUnits {
		if len(units) > 1 {
			unitMismatches++
		}
	}

	keys := make([]buKey, 0, len(accs))
	for k := range accs {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].bucket != keys[j].bucket {
			return keys[i].bucket < keys[j].bucket
		}
		return keys[i].unit < keys[j].unit
	})

	out := make([]NativeUnitUsageSummary, 0, len(keys))
	for _, k := range keys {
		a := accs[k]
		if a.sum.ValidTicks > 0 {
			a.sum.MeanCoveragePct = a.covSum / float64(a.sum.ValidTicks)
			a.sum.MinCoveragePct = a.covMin
		}
		if a.sum.ObservedNativeDelta > 0 {
			a.sum.ResidualRatio = a.sum.SumAbsResidual / a.sum.ObservedNativeDelta
		}
		if len(a.sum.InvalidByReason) == 0 {
			a.sum.InvalidByReason = nil
		}
		if len(a.roles) > 0 {
			rKeys := make([]string, 0, len(a.roles))
			for rk := range a.roles {
				rKeys = append(rKeys, rk)
			}
			sort.Strings(rKeys)
			for _, rk := range rKeys {
				a.sum.ByRoleGroup = append(a.sum.ByRoleGroup, *a.roles[rk])
			}
		}
		out = append(out, a.sum)
	}
	return out, unitMismatches
}

func normalizeUnit(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "calls", "call":
		return "calls"
	case "wtu":
		return "WTU"
	case "":
		return "unknown"
	default:
		return strings.TrimSpace(raw)
	}
}

// --- PolicyOpt Task-vs-Switch & 21-Param Audit ---

func runPolicyOptAudit(d *replayData) PolicyOptAudit {
	audit := PolicyOptAudit{
		DirectionCounts:      make(map[string]int),
		SwitchKindCounts:     make(map[string]int),
		ParamScopeCounts:     make(map[string]int),
		TotalTaperTrials:     len(d.TaperTrials),
		CutoffMaskedTrials:   d.CutoffMaskedTpr,
		JevObservationsCount: len(d.JevObservations),
		JevOutcomesCount:     len(d.JevOutcomes),
	}

	// 1. 21-param consumer audit check directly via policyopt.
	if err := policyopt.ValidateParamAudit(); err != nil {
		audit.ParamAuditError = err.Error()
		audit.ParamAudit21OK = false
	} else {
		audit.ParamAudit21OK = true
	}
	catalog := policyopt.ParamAuditCatalog()
	audit.ParamAuditTotalKeys = len(catalog)
	for _, entry := range catalog {
		audit.ParamScopeCounts[string(entry.Scope)]++
	}
	if audit.ParamAuditTotalKeys != len(policy.ParamKeys) {
		audit.ParamAudit21OK = false
	}

	// 2. Joined evaluations count (<= cutoff).
	for _, obs := range d.JevObservations {
		if obs.Blocked {
			continue
		}
		if out, ok := d.JevOutcomes[obs.DecisionID]; ok && (out.ActualLabel != "" || out.HasSuccess) {
			audit.JoinedEvaluationsCount++
		} else {
			audit.PendingEvaluationsCount++
		}
	}

	// 3. Task-vs-switch separation, direction labeling, cost duplication, and savings guard audit.
	cat, _ := modeltaper.BuiltinCatalog()
	var obs []modeltaper.Observation
	for idx, tr := range d.TaperTrials {
		if strings.EqualFold(strings.TrimSpace(tr.OutcomeStatus), "pending") {
			audit.PendingTaperTrials++
			continue
		}
		completed, outcome, accepted := normalizeReplayTrialOutcome(tr)
		if !completed {
			audit.IncompleteTaperTrials++
			continue
		}
		prof := matchReplayTrialProfile(cat, tr.InitialModel, tr.CheckpointGroup, tr.FinalModel)
		if prof == "default" {
			audit.DefaultProfileSkipped++
			continue
		}
		audit.EligibleCompletedTrials++

		catName := tr.Category
		if catName != "thinking_effort" && catName != "model_tier" {
			catName = "model_tier"
		}
		trialKey := nonEmpty(tr.TrialID, fmt.Sprintf("%s:%s:%d", tr.SwarmID, tr.TaskName, idx))
		costValid := isReplayTrialCostValid(tr)
		costUSD := 0.0
		if costValid {
			costUSD = tr.CostEstimateUSD
			audit.CostValidTrials++
			audit.RawValidTrialCostUSD += costUSD
		} else {
			audit.CostInvalidTrials++
		}

		hasDown := false
		hasUp := false
		hasSingleJump := false
		firstDownCold := false
		firstUpCold := false
		var taskCtxTokens int64
		if tr.TotalModelCalls > 0 && tr.InputTokens > 0 {
			taskCtxTokens = tr.InputTokens / int64(tr.TotalModelCalls)
		}

		for swIdx, sw := range tr.Switches {
			dir, swKind, swAction, isProvablyUpward := classifyReplaySwitch(cat, sw, catName, tr.CheckpointGroup)
			audit.DirectionCounts[dir]++
			audit.SwitchKindCounts[swKind]++
			if strings.EqualFold(strings.TrimSpace(sw.Action), "taper_start") {
				if dir == "up" {
					audit.UpwardStartSwitches++
				} else if isProvablyUpward && dir == "down" {
					audit.MislabeledUpwardStarts++
				}
			}
			if swIdx == 0 && sw.ContextTokens > 0 {
				taskCtxTokens = sw.ContextTokens
			}
			switch dir {
			case "down":
				if !hasDown {
					firstDownCold = sw.CacheColdBefore
				}
				hasDown = true
				if swAction == policy.ActionSingleJump {
					hasSingleJump = true
				}
			case "up":
				if !hasUp {
					firstUpCold = sw.CacheColdBefore
				}
				hasUp = true
			}
			swProf := matchReplayTrialProfile(cat, sw.FromModel, tr.CheckpointGroup, tr.InitialModel)
			if swProf == "default" {
				swProf = prof
			}
			obs = append(obs, modeltaper.Observation{
				CachePreserved:  sw.CachePreserved,
				Head:            fmt.Sprintf("replay-sw-%s-%d", trialKey, swIdx),
				Profile:         swProf,
				ObservationKind: modeltaper.ObservationKindSwitch,
				SwitchKind:      swKind,
				Action:          swAction,
				Pair:            policy.NormalizePair(sw.FromModel, sw.ToModel),
				Outcome:         outcome,
				State: policy.State{
					Direction:    dir,
					Category:     catName,
					ContextBin:   policy.BinContext(sw.ContextTokens),
					CacheState:   policy.BinCacheState(sw.CacheColdBefore),
					RemainingBin: policy.BinRemaining(max(1, tr.TotalModelCalls-sw.ModelCalls)),
				},
				ContextTokens: sw.ContextTokens,
				Generation:    uint64(max(1, tr.Generation)),
				Accepted:      accepted,
				Gen1Accepted:  tr.Gen1Accepted,
				Completed:     completed,
				CostValid:     false,
				SavingsValid:  false,
			})
		}

		taskDir := "down"
		taskAction := policy.ActionKeep
		taskCache := "cold"
		switch {
		case len(tr.Switches) == 0:
		case hasDown:
			taskDir = "down"
			if hasSingleJump {
				taskAction = policy.ActionSingleJump
			} else {
				taskAction = policy.ActionStep
			}
			taskCache = policy.BinCacheState(firstDownCold)
		case hasUp:
			taskDir = "up"
			taskAction = policy.ActionEscalate
			taskCache = policy.BinCacheState(firstUpCold)
		}

		obs = append(obs, modeltaper.Observation{
			Head:            "replay-task-" + trialKey,
			Profile:         prof,
			ObservationKind: modeltaper.ObservationKindTaskOutcome,
			Action:          taskAction,
			Outcome:         outcome,
			State: policy.State{
				Direction:    taskDir,
				Category:     catName,
				ContextBin:   policy.BinContext(taskCtxTokens),
				CacheState:   taskCache,
				RemainingBin: policy.BinRemaining(max(1, tr.TotalModelCalls)),
			},
			CostUSD:         costUSD,
			ContextTokens:   taskCtxTokens,
			Generation:      uint64(max(1, tr.Generation)),
			EscalationCount: tr.EscalationCount,
			DissentCount:    tr.DissentCount,
			Accepted:        accepted,
			Gen1Accepted:    tr.Gen1Accepted,
			Completed:       completed,
			CostValid:       costValid,
			SavingsValid:    false,
		})
	}

	taskObs, swObs, _ := modeltaper.PartitionObservations(obs)
	audit.TaskOutcomeObservations = len(taskObs)
	audit.SwitchObservations = len(swObs)
	for _, so := range swObs {
		if so.CostValid || so.CostUSD != 0 {
			audit.SwitchObsWithCostValid++
		}
	}

	if cat != nil && len(obs) > 0 {
		replayed := cat.ReplayObservationsWithMin(obs, 1)
		for _, r := range replayed {
			audit.ReplayedTaskTrials += r.Accepted + r.Rejected
			audit.ReplayedTaskCostUSD += r.TotalCostUSD
			audit.ReplayedSavingsValidN += r.SavingsValidN
		}
	}
	audit.CostDeltaUSD = math.Abs(audit.ReplayedTaskCostUSD - audit.RawValidTrialCostUSD)
	audit.TaskSwitchSeparationOK = audit.TaskOutcomeObservations == audit.EligibleCompletedTrials &&
		audit.ReplayedTaskTrials == audit.EligibleCompletedTrials &&
		audit.SwitchObsWithCostValid == 0
	audit.ZeroCostDuplicationOK = audit.CostDeltaUSD <= 1e-6
	audit.UpwardStartLabelingOK = audit.MislabeledUpwardStarts == 0
	audit.MissingSavingsGuardedOK = audit.ReplayedSavingsValidN == 0
	audit.AllChecksPassed = audit.TaskSwitchSeparationOK &&
		audit.ZeroCostDuplicationOK &&
		audit.UpwardStartLabelingOK &&
		audit.MissingSavingsGuardedOK &&
		audit.ParamAudit21OK
	return audit
}

func matchReplayTrialProfile(cat *modeltaper.Catalog, names ...string) string {
	if cat == nil {
		return "default"
	}
	for _, raw := range names {
		if id := cat.Match(raw); id != "default" {
			return id
		}
	}
	for _, raw := range names {
		s := strings.ToLower(strings.TrimSpace(raw))
		if s == "" {
			continue
		}
		if id := cat.Match(strings.TrimPrefix(s, "model_synth_")); id != "default" {
			return id
		}
		if strings.Contains(s, "flash-lite") || strings.Contains(s, "flash_lite") {
			if id := cat.Match("flash-lite"); id != "default" {
				return id
			}
		}
		if strings.Contains(s, "flash") {
			if id := cat.Match("flash"); id != "default" {
				return id
			}
		}
		if strings.Contains(s, "pro") {
			if id := cat.Match("pro"); id != "default" {
				return id
			}
		}
	}
	return "default"
}

func isReplayTrialCostValid(tr decisions.TaperTrial) bool {
	if tr.CostValid != nil && !*tr.CostValid {
		return false
	}
	if math.IsNaN(tr.CostEstimateUSD) || math.IsInf(tr.CostEstimateUSD, 0) || tr.CostEstimateUSD < 0 {
		return false
	}
	if tr.Notes != "" {
		for _, tok := range strings.Split(tr.Notes, ";") {
			switch strings.TrimSpace(tok) {
			case "remote_aggregate_only", "remote_total_tokens_only", "remote_tokens_unavailable":
				return false
			}
		}
	}
	return true
}

func normalizeReplayTrialOutcome(tr decisions.TaperTrial) (completed bool, outcome string, accepted bool) {
	status := strings.ToLower(strings.TrimSpace(tr.OutcomeStatus))
	accepted = tr.Accepted || tr.Gen1Accepted
	switch status {
	case "incomplete", "skip", "skipped", "cancel", "cancelled", "supersede", "superseded":
		return false, "incomplete", false
	case "accept", "accepted":
		return true, "accept", true
	case "reject", "rejected":
		return true, "reject", false
	default:
		if accepted {
			return true, "accept", true
		}
		return true, "reject", false
	}
}

type replayModelPos struct {
	checkpoint string
	ladderIdx  int
	rank       int
	effort     int
}

func resolveReplayModelPos(cat *modeltaper.Catalog, raw, catName, cpGroup string) replayModelPos {
	pos := replayModelPos{ladderIdx: -1}
	s := strings.TrimSpace(raw)
	if s == "" {
		return pos
	}
	mp := modelprofile.Active()
	ladder := mp.EscalationLadder()
	findIdx := func(cand string) int {
		for i, item := range ladder {
			if strings.EqualFold(strings.TrimSpace(item), strings.TrimSpace(cand)) {
				return i
			}
		}
		return -1
	}
	pos.ladderIdx = findIdx(s)
	if spec, ok := mp.FindModel(s); ok {
		if pos.ladderIdx < 0 {
			pos.ladderIdx = findIdx(spec.Alias)
		}
		if pos.ladderIdx < 0 {
			pos.ladderIdx = findIdx(spec.Code)
		}
		if spec.Rank > 0 {
			pos.rank = spec.Rank
		}
		pos.checkpoint = strings.ToLower(strings.TrimSpace(spec.Checkpoint))
	}
	if cat != nil {
		if id := cat.Match(s); id != "default" {
			if pos.ladderIdx < 0 {
				pos.ladderIdx = findIdx(id)
			}
			if t, ok := cat.Get(id); ok && pos.rank == 0 && t.Params.BaseRank > 0 {
				pos.rank = t.Params.BaseRank
			}
		}
	}
	norm := strings.TrimPrefix(policy.Normalize(s), "model-synth-")
	if idx := strings.LastIndexByte(norm, '/'); idx >= 0 {
		norm = norm[idx+1:]
	}
	switch {
	case strings.Contains(norm, "flash-lite") || norm == "lite":
		if pos.rank == 0 {
			pos.rank = 1
		}
	case strings.Contains(norm, "pro-max") || strings.Contains(norm, "pro-next") || strings.Contains(norm, "frontier"):
		if pos.rank == 0 {
			pos.rank = 4
		}
	case strings.Contains(norm, "flash"):
		if pos.rank == 0 {
			pos.rank = 2
		}
	case norm == "pro" || strings.HasPrefix(norm, "pro-") || strings.Contains(norm, "pro-tier"):
		if pos.rank == 0 {
			pos.rank = 3
		}
	}
	if pos.rank != 4 || !strings.Contains(norm, "pro-max") {
		parts := strings.Split(norm, "-")
		if len(parts) > 0 {
			switch parts[len(parts)-1] {
			case "minimal":
				pos.effort = 1
			case "low":
				pos.effort = 2
			case "med", "medium":
				pos.effort = 3
			case "high":
				pos.effort = 4
			case "xhigh", "highest":
				pos.effort = 5
			case "max":
				pos.effort = 6
			}
		}
	}
	if pos.checkpoint == "" && catName == "thinking_effort" && cpGroup != "" {
		pos.checkpoint = strings.ToLower(strings.TrimSpace(cpGroup))
	}
	return pos
}

func classifyReplaySwitch(cat *modeltaper.Catalog, sw decisions.TaperSwitchEvent, catName, cpGroup string) (dir, switchKind, action string, provablyUpward bool) {
	fromPos := resolveReplayModelPos(cat, sw.FromModel, catName, cpGroup)
	toPos := resolveReplayModelPos(cat, sw.ToModel, catName, cpGroup)
	switch {
	case fromPos.ladderIdx >= 0 && toPos.ladderIdx >= 0 && fromPos.ladderIdx != toPos.ladderIdx:
		if toPos.ladderIdx > fromPos.ladderIdx {
			dir, provablyUpward = "up", true
		} else {
			dir = "down"
		}
	case fromPos.rank > 0 && toPos.rank > 0 && fromPos.rank != toPos.rank:
		if toPos.rank > fromPos.rank {
			dir, provablyUpward = "up", true
		} else {
			dir = "down"
		}
	case fromPos.effort > 0 && toPos.effort > 0 && fromPos.effort != toPos.effort &&
		(fromPos.checkpoint == "" || toPos.checkpoint == "" || fromPos.checkpoint == toPos.checkpoint):
		if toPos.effort > fromPos.effort {
			dir, provablyUpward = "up", true
		} else {
			dir = "down"
		}
	case sw.FromRank > 0 && sw.ToRank > 0 && sw.FromRank != sw.ToRank:
		if sw.ToRank > sw.FromRank {
			dir, provablyUpward = "up", true
		} else {
			dir = "down"
		}
	case strings.EqualFold(strings.TrimSpace(sw.Direction), decisions.TaperDirectionUp):
		dir, provablyUpward = "up", true
	case strings.EqualFold(strings.TrimSpace(sw.Direction), decisions.TaperDirectionDown):
		dir = "down"
	case strings.EqualFold(strings.TrimSpace(sw.Action), "escalate"):
		dir, provablyUpward = "up", true
	default:
		dir = "unknown"
	}

	isStart := strings.EqualFold(strings.TrimSpace(sw.Action), "taper_start")
	switch dir {
	case "up":
		action = policy.ActionEscalate
		if isStart {
			switchKind = modeltaper.SwitchKindColdStartUpgrade
		} else {
			switchKind = modeltaper.SwitchKindMidTaskEscalate
		}
	case "down":
		if sw.IsSingleJump {
			action = policy.ActionSingleJump
		} else {
			action = policy.ActionStep
		}
		if isStart {
			switchKind = modeltaper.SwitchKindColdStartDowngrade
		} else if sw.IsSingleJump {
			switchKind = modeltaper.SwitchKindMidTaskSingleJump
		} else {
			switchKind = modeltaper.SwitchKindMidTaskStep
		}
	default:
		action = policy.ActionKeep
		if isStart {
			switchKind = modeltaper.SwitchKindColdStartUnknown
		} else {
			switchKind = modeltaper.SwitchKindMidTaskUnknown
		}
	}
	return dir, switchKind, action, provablyUpward
}

// --- Route Trace A/A Parity Check ---

func isCompleteRouteTrace(tr decisions.RouteTrace) bool {
	if strings.TrimSpace(tr.EntryPoint) == "" || strings.TrimSpace(tr.BaselineModel) == "" || strings.TrimSpace(tr.BaselineBucket) == "" {
		return false
	}
	var buckets []replayRouteBucket
	if strings.TrimSpace(tr.BucketsJSON) == "" || json.Unmarshal([]byte(tr.BucketsJSON), &buckets) != nil || len(buckets) == 0 {
		return false
	}
	var elig, rej []replayRouteCandidate
	if strings.TrimSpace(tr.EligibleCandidatesJSON) != "" && json.Unmarshal([]byte(tr.EligibleCandidatesJSON), &elig) != nil {
		return false
	}
	if strings.TrimSpace(tr.RejectedCandidatesJSON) != "" && json.Unmarshal([]byte(tr.RejectedCandidatesJSON), &rej) != nil {
		return false
	}
	return len(elig)+len(rej) > 0
}

func runAAParityCheck(d *replayData) (AAParityReport, []UnknownFieldMask) {
	aa, _, masks := runAAParityAndE0Matrix(d)
	return aa, masks
}

func runAAParityAndE0Matrix(d *replayData) (AAParityReport, E0ExposureMatrix, []UnknownFieldMask) {
	rep := AAParityReport{
		TotalTraces: len(d.RouteTraces),
	}
	type armKey struct {
		expID, arm string
	}
	armMap := make(map[armKey]*AAParityArmStats)
	epMap := make(map[string]*E0EntryPointStats, len(canonicalRouteEntryPoints)+2)
	canonicalSet := make(map[string]bool, len(canonicalRouteEntryPoints))
	for _, cep := range canonicalRouteEntryPoints {
		canonicalSet[cep] = true
		epMap[cep] = &E0EntryPointStats{EntryPoint: cep, Canonical: true}
	}
	mismatchMap := make(map[string]*ShadowMismatchBreakdown)
	recordMismatchCategory := func(reason, classification, desc, sample string) {
		mb := mismatchMap[reason]
		if mb == nil {
			mb = &ShadowMismatchBreakdown{
				Reason:         reason,
				Classification: classification,
				Description:    desc,
			}
			mismatchMap[reason] = mb
		}
		mb.Count++
		if sample != "" && len(mb.SampleDetails) < maxMismatchSamples {
			mb.SampleDetails = append(mb.SampleDetails, sample)
		}
	}

	var masks []UnknownFieldMask

	addMismatch := func(msg string) {
		if len(rep.MismatchDetails) < maxMismatchSamples {
			rep.MismatchDetails = append(rep.MismatchDetails, msg)
		}
	}

	for _, tr := range d.RouteTraces {
		var flags replayRouteFlags
		if strings.TrimSpace(tr.ResolvedFlagsJSON) != "" {
			_ = json.Unmarshal([]byte(tr.ResolvedFlagsJSON), &flags)
		}
		epKey := nonEmpty(strings.TrimSpace(tr.EntryPoint), "(empty)")
		eps := epMap[epKey]
		if eps == nil {
			eps = &E0EntryPointStats{EntryPoint: epKey, Canonical: canonicalSet[epKey]}
			epMap[epKey] = eps
		}
		eps.Traces++
		if tr.Provisional {
			eps.ProvisionalTraces++
		}
		if tr.FlagActuallyRead {
			eps.FlagActuallyReadCount++
		}
		p2Mode := strings.ToLower(strings.TrimSpace(flags.Phase2WindowMode))
		p2ExpID := nonEmpty(strings.TrimSpace(flags.Phase2ExperimentID), strings.TrimSpace(tr.ExperimentID))
		p2Arm := strings.ToLower(nonEmpty(strings.TrimSpace(flags.Phase2AssignedArm), strings.TrimSpace(tr.AssignedArm)))
		isPhase2Trace := p2Mode == placement.Phase2WindowModeShadow ||
			p2Mode == placement.Phase2WindowModeAA ||
			p2Mode == placement.Phase2WindowModeCanary ||
			strings.HasPrefix(p2ExpID, "exp-phase2-")
		if isPhase2Trace {
			eps.Phase2ActiveTraces++
			switch p2Arm {
			case placement.Phase2WindowArmControl:
				eps.ControlArmTraces++
			case placement.Phase2WindowArmTreatment:
				eps.TreatmentArmTraces++
			}
		}

		if tr.ExperimentID != "" || tr.AssignedArm != "" {
			ak := armKey{expID: nonEmpty(tr.ExperimentID, "none"), arm: nonEmpty(tr.AssignedArm, "unassigned")}
			st := armMap[ak]
			if st == nil {
				st = &AAParityArmStats{ExperimentID: ak.expID, Arm: ak.arm}
				armMap[ak] = st
			}
			st.Traces++
			if tr.FlagActuallyRead {
				st.FlagReadCount++
			}
			if tr.ShadowDiffers {
				st.ShadowDiffs++
			}
			if isCompleteRouteTrace(tr) {
				st.CompleteTraces++
			}
		}

		if !isCompleteRouteTrace(tr) {
			rep.IncompleteTraces++
			eps.IncompleteTraces++
			continue
		}
		rep.CompleteTraces++
		eps.CompleteTraces++

		var (
			buckets []replayRouteBucket
			elig    []replayRouteCandidate
			rej     []replayRouteCandidate
		)
		_ = json.Unmarshal([]byte(tr.BucketsJSON), &buckets)
		if strings.TrimSpace(tr.EligibleCandidatesJSON) != "" {
			_ = json.Unmarshal([]byte(tr.EligibleCandidatesJSON), &elig)
		}
		if strings.TrimSpace(tr.RejectedCandidatesJSON) != "" {
			_ = json.Unmarshal([]byte(tr.RejectedCandidatesJSON), &rej)
		}

		// 1. Baseline A/A check: when shadow flag was OFF, trace must have zero shadow diff/model/bucket.
		if !flags.ShadowWindowPolicy && (tr.ShadowDiffers || strings.TrimSpace(tr.ShadowModel) != "" || strings.TrimSpace(tr.ShadowBucket) != "") {
			rep.BaselineMismatches++
			eps.BaselineMismatches++
			detail := fmt.Sprintf("%s [%s]: shadow disabled but recorded shadow_model=%q shadow_bucket=%q shadow_differs=%t",
				tr.DecisionID, epKey, tr.ShadowModel, tr.ShadowBucket, tr.ShadowDiffers)
			addMismatch(detail)
			recordMismatchCategory(
				"genuine_baseline_aa_leak",
				MismatchClassGenuine,
				"shadow evaluation disabled but trace recorded non-empty shadow model/bucket or shadow_differs=true",
				detail,
			)
		} else {
			rep.BaselineParityMatches++
			eps.BaselineParityMatches++
		}

		// 2. Deterministic offline re-evaluation of placement.EvaluateShadowWindowPolicy.
		now := time.Unix(0, tr.CreatedAtNs).UTC()
		shadowBuckets := make(map[string]placement.ShadowBucketState, len(buckets))
		forecastByBucket := make(map[string]placement.DemandForecast, len(buckets))
		for _, b := range buckets {
			if b.BucketID == "" {
				continue
			}
			shadowBuckets[b.BucketID] = placement.ShadowBucketState{
				ResetAt:                b.ResetAt,
				BucketID:               b.BucketID,
				Unit:                   b.Unit,
				Capacity:               b.Capacity,
				RemainingUnits:         b.RemainingUnits,
				TargetReserveUnits:     b.TargetReserveUnits,
				OutstandingCommitUnits: b.OutstandingCommitUnits,
				WindowHours:            b.WindowHours,
				Fresh:                  b.Fresh,
				KnownDeadline:          b.KnownDeadline,
				Frozen:                 b.Frozen,
				Degraded:               b.Degraded,
			}
			if strings.EqualFold(strings.TrimSpace(b.Unit), "calls") {
				hrsLeft := b.WindowHours
				if b.KnownDeadline && !b.ResetAt.IsZero() {
					hrsLeft = max(0.0, b.ResetAt.Sub(now).Hours())
				}
				forecastByBucket[b.BucketID] = placement.EstimateDemandForecast(
					hrsLeft,
					tr.QueueReady,
					nil,
					defaultEstCallsPerTask,
					defaultEstCallsPerTask*2.0,
				)
			}
		}
		hardPinned := strings.EqualFold(strings.TrimSpace(tr.RankFloorReason), "hard_pinned")
		cands := make([]placement.ShadowCandidate, 0, len(elig)+len(rej))
		appendCand := func(c replayRouteCandidate) {
			cands = append(cands, placement.ShadowCandidate{
				ModelEnum:           c.ModelEnum,
				ModelLabel:          c.ModelLabel,
				Alias:               c.Alias,
				BucketID:            c.BucketID,
				Family:              c.Family,
				Rank:                c.Rank,
				QualityEligible:     c.QualityEligible,
				SameWindow:          c.SameWindow,
				HardPinned:          hardPinned,
				StrictFamilyBlocked: c.StrictFamilyBlocked,
				RankFloorBlocked:    c.RankFloorBlocked,
				ReworkBlocked:       c.ReworkBlocked,
			})
		}
		for _, c := range elig {
			appendCand(c)
		}
		for _, c := range rej {
			appendCand(c)
		}
		replayed := placement.EvaluateShadowWindowPolicy(placement.ShadowWindowInput{
			Now:              now,
			BaselineModel:    tr.BaselineModel,
			BaselineBucket:   tr.BaselineBucket,
			Buckets:          shadowBuckets,
			Candidates:       cands,
			ForecastByBucket: forecastByBucket,
		})
		if replayed.Differs {
			rep.ShadowRecommendedDiffs++
			eps.ShadowRecommendedDiffs++
		}
		if flags.ShadowWindowPolicy {
			rep.ShadowRecordedTraces++
			eps.ShadowRecordedTraces++
			recModel := strings.TrimSpace(tr.ShadowModel)
			recBucket := strings.TrimSpace(tr.ShadowBucket)
			baseModel := strings.TrimSpace(tr.BaselineModel)
			baseBucket := strings.TrimSpace(tr.BaselineBucket)
			gotModel := strings.TrimSpace(replayed.RecommendedModel)
			gotBucket := strings.TrimSpace(replayed.RecommendedBucket)
			if recModel == gotModel && recBucket == gotBucket && tr.ShadowDiffers == replayed.Differs {
				rep.ShadowReplayMatches++
				eps.ShadowReplayMatches++
			} else {
				rep.ShadowReplayMismatches++
				eps.ShadowReplayMismatches++
				detail := fmt.Sprintf("%s [%s]: shadow replay mismatch recorded=(%s,%s,%t) replayed=(%s,%s,%t,reason=%s)",
					tr.DecisionID, epKey, recModel, recBucket, tr.ShadowDiffers, gotModel, gotBucket, replayed.Differs, replayed.Reason)
				addMismatch(detail)
				// Classify pre-p2c_t1 historical intra-bucket churn vs genuine parity mismatch.
				// Re-evaluating with BaselineBucket="" mirrors pre-p2c_t1 EvaluateShadowWindowPolicy
				// (where isSameShadowBucket was absent) while preserving all safety guards and ranking.
				histChurn := false
				if tr.ShadowDiffers && baseBucket != "" && strings.EqualFold(recBucket, baseBucket) && !strings.EqualFold(recModel, baseModel) {
					preP2cT1 := placement.EvaluateShadowWindowPolicy(placement.ShadowWindowInput{
						Now:              now,
						BaselineModel:    tr.BaselineModel,
						BaselineBucket:   "",
						Buckets:          shadowBuckets,
						Candidates:       cands,
						ForecastByBucket: forecastByBucket,
					})
					histChurn = preP2cT1.Differs &&
						strings.TrimSpace(preP2cT1.RecommendedModel) == recModel &&
						strings.TrimSpace(preP2cT1.RecommendedBucket) == recBucket
				}
				if histChurn {
					rep.HistoricalIntraBucketChurn++
					eps.HistoricalIntraBucketChurn++
					recordMismatchCategory(
						"historical_intra_bucket_churn_fixed_p2c_t1",
						MismatchClassHistoricalP2cT1,
						"pre-p2c_t1 live trace switched within baseline bucket; suppressed by Phase 2 same_bucket_as_baseline guard",
						detail,
					)
				} else {
					rep.GenuineShadowMismatches++
					eps.GenuineShadowMismatches++
					if tr.ShadowDiffers != replayed.Differs {
						recordMismatchCategory(
							"genuine_recommendation_differs_mismatch",
							MismatchClassGenuine,
							"live and offline shadow evaluators disagreed on differs/cross-bucket recommendation",
							detail,
						)
					} else {
						recordMismatchCategory(
							"genuine_model_or_bucket_mismatch",
							MismatchClassGenuine,
							"live and offline shadow evaluators selected different recommended model or bucket",
							detail,
						)
					}
				}
			}
		}
	}

	if rep.CompleteTraces > 0 {
		rep.BaselineParityPct = pctOf(rep.BaselineParityMatches, rep.CompleteTraces)
		rep.ShadowDiffRatePct = pctOf(rep.ShadowRecommendedDiffs, rep.CompleteTraces)
	}
	if rep.ShadowRecordedTraces > 0 {
		rep.ShadowReplayParityPct = pctOf(rep.ShadowReplayMatches, rep.ShadowRecordedTraces)
		rep.AdjustedShadowReplayParityPct = pctOf(rep.ShadowReplayMatches+rep.HistoricalIntraBucketChurn, rep.ShadowRecordedTraces)
	}
	rep.ParityPassed = rep.BaselineMismatches == 0 && rep.ShadowReplayMismatches == 0
	rep.AdjustedParityPassed = rep.BaselineMismatches == 0 && rep.GenuineShadowMismatches == 0

	if len(mismatchMap) > 0 {
		reasons := make([]string, 0, len(mismatchMap))
		for r := range mismatchMap {
			reasons = append(reasons, r)
		}
		sort.Slice(reasons, func(i, j int) bool {
			ci, cj := mismatchMap[reasons[i]].Classification, mismatchMap[reasons[j]].Classification
			if ci != cj {
				return ci < cj
			}
			return reasons[i] < reasons[j]
		})
		for _, r := range reasons {
			rep.MismatchBreakdown = append(rep.MismatchBreakdown, *mismatchMap[r])
		}
	}

	if len(armMap) > 0 {
		keys := make([]armKey, 0, len(armMap))
		for k := range armMap {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].expID != keys[j].expID {
				return keys[i].expID < keys[j].expID
			}
			return keys[i].arm < keys[j].arm
		})
		for _, k := range keys {
			rep.ArmBreakdown = append(rep.ArmBreakdown, *armMap[k])
		}
	}

	// Build deterministic E0 Entry-Point Exposure Matrix: 7 canonical entry points first, then any extra sorted.
	var extraEPs []string
	for k := range epMap {
		if !canonicalSet[k] {
			extraEPs = append(extraEPs, k)
		}
	}
	sort.Strings(extraEPs)
	orderedEPs := make([]string, 0, len(canonicalRouteEntryPoints)+len(extraEPs))
	orderedEPs = append(orderedEPs, canonicalRouteEntryPoints...)
	orderedEPs = append(orderedEPs, extraEPs...)

	e0 := E0ExposureMatrix{
		MismatchBreakdown:             append([]ShadowMismatchBreakdown(nil), rep.MismatchBreakdown...),
		RawShadowReplayParityPct:      rep.ShadowReplayParityPct,
		AdjustedShadowReplayParityPct: rep.AdjustedShadowReplayParityPct,
		TotalTraces:                   rep.TotalTraces,
		CompleteTraces:                rep.CompleteTraces,
		ShadowRecordedTraces:          rep.ShadowRecordedTraces,
		ShadowReplayMatches:           rep.ShadowReplayMatches,
		ShadowReplayMismatches:        rep.ShadowReplayMismatches,
		HistoricalIntraBucketChurn:    rep.HistoricalIntraBucketChurn,
		GenuineShadowMismatches:       rep.GenuineShadowMismatches,
		BaselineMismatches:            rep.BaselineMismatches,
	}
	for _, epKey := range orderedEPs {
		eps := epMap[epKey]
		if eps.Traces > 0 {
			eps.FlagActuallyReadPct = pctOf(eps.FlagActuallyReadCount, eps.Traces)
		}
		if eps.CompleteTraces > 0 {
			eps.ShadowDiffRatePct = pctOf(eps.ShadowRecommendedDiffs, eps.CompleteTraces)
		}
		if eps.ShadowRecordedTraces > 0 {
			eps.ShadowReplayParityPct = pctOf(eps.ShadowReplayMatches, eps.ShadowRecordedTraces)
			eps.AdjustedShadowReplayParityPct = pctOf(eps.ShadowReplayMatches+eps.HistoricalIntraBucketChurn, eps.ShadowRecordedTraces)
		}
		e0.TotalFlagActuallyReadCount += eps.FlagActuallyReadCount
		if eps.Canonical && eps.Traces > 0 {
			e0.CanonicalEntryPointsCovered++
			if eps.FlagActuallyReadCount == eps.Traces {
				e0.CanonicalEntryPointsRead100++
			}
		}
		e0.EntryPoints = append(e0.EntryPoints, *eps)
	}
	if e0.TotalTraces > 0 {
		e0.TotalFlagActuallyReadPct = pctOf(e0.TotalFlagActuallyReadCount, e0.TotalTraces)
	}
	e0.AllCanonicalCovered = e0.CanonicalEntryPointsCovered == len(canonicalRouteEntryPoints)

	switch {
	case e0.TotalTraces == 0 || e0.CompleteTraces == 0:
		e0.Status = GateInsufficientData
		e0.Summary = fmt.Sprintf("0 complete route traces (%d total) at cutoff", e0.TotalTraces)
	case e0.BaselineMismatches > 0 || e0.GenuineShadowMismatches > 0:
		e0.Status = GateFail
		e0.Summary = fmt.Sprintf("genuine parity failures detected (baseline_mismatches=%d genuine_shadow_mismatches=%d historical_p2c_t1_churn=%d)",
			e0.BaselineMismatches, e0.GenuineShadowMismatches, e0.HistoricalIntraBucketChurn)
	case e0.HistoricalIntraBucketChurn > 0:
		e0.Status = GateWarn
		e0.Summary = fmt.Sprintf("raw shadow parity %.2f%% (%d/%d), 100%% of %d mismatch(es) explained by historical pre-p2c_t1 intra-bucket churn (adjusted parity=%.2f%%, covered=%d/%d entry points)",
			e0.RawShadowReplayParityPct, e0.ShadowReplayMatches, e0.ShadowRecordedTraces,
			e0.HistoricalIntraBucketChurn, e0.AdjustedShadowReplayParityPct,
			e0.CanonicalEntryPointsCovered, len(canonicalRouteEntryPoints))
	case !e0.AllCanonicalCovered || e0.CanonicalEntryPointsRead100 < len(canonicalRouteEntryPoints):
		e0.Status = GateWarn
		e0.Summary = fmt.Sprintf("partial E0 entry-point coverage (%d/%d canonical entry points covered, %d/%d at 100%% flag_actually_read) with 100%% parity",
			e0.CanonicalEntryPointsCovered, len(canonicalRouteEntryPoints), e0.CanonicalEntryPointsRead100, len(canonicalRouteEntryPoints))
	default:
		e0.Status = GatePass
		e0.Summary = fmt.Sprintf("all %d canonical entry points covered with 100%% flag_actually_read and %.2f%% live-vs-replay parity (%d/%d)",
			len(canonicalRouteEntryPoints), e0.RawShadowReplayParityPct, e0.ShadowReplayMatches, e0.ShadowRecordedTraces)
	}

	if rep.IncompleteTraces > 0 {
		masks = append(masks, UnknownFieldMask{
			Domain:       "route_traces",
			Field:        "candidates_and_buckets_snapshot",
			Reason:       "incomplete_route_trace_snapshot",
			MissingCount: rep.IncompleteTraces,
			TotalCount:   rep.TotalTraces,
			MissingPct:   pctOf(rep.IncompleteTraces, rep.TotalTraces),
		})
	}
	return rep, e0, masks
}

// --- Phase 2 E1 Eligible-Cohort Readout & Pass/Stop Gates ---

func isFlashNextCandidate(c replayRouteCandidate) bool {
	fam := strings.ToLower(strings.TrimSpace(c.Family))
	if (fam == "" || fam == "google" || fam == "gemini") && c.Rank > 0 {
		return c.Rank == 2
	}
	modelText := strings.ToLower(c.Alias + " " + c.ModelLabel + " " + c.ModelEnum)
	if strings.TrimSpace(modelText) != "" {
		return strings.Contains(modelText, "flash") && !strings.Contains(modelText, "lite")
	}
	bucketText := strings.ToLower(c.BucketID)
	return strings.Contains(bucketText, "flash") && !strings.Contains(bucketText, "lite")
}

func isFlashNextRouteChoice(model, bucket string, elig, rej []replayRouteCandidate) bool {
	m := strings.TrimSpace(model)
	b := strings.TrimSpace(bucket)
	if m != "" {
		for _, list := range [][]replayRouteCandidate{elig, rej} {
			for _, c := range list {
				if strings.EqualFold(c.ModelEnum, m) || strings.EqualFold(c.ModelLabel, m) || strings.EqualFold(c.Alias, m) {
					return isFlashNextCandidate(c)
				}
			}
		}
		lowM := strings.ToLower(m)
		if strings.Contains(lowM, "lite") || strings.Contains(lowM, "pro") {
			return false
		}
		return strings.Contains(lowM, "flash")
	}
	if b != "" {
		for _, list := range [][]replayRouteCandidate{elig, rej} {
			for _, c := range list {
				if strings.EqualFold(c.BucketID, b) {
					return isFlashNextCandidate(c)
				}
			}
		}
		lowB := strings.ToLower(b)
		return strings.Contains(lowB, "flash") && !strings.Contains(lowB, "lite")
	}
	return false
}

func inferModelFamilyFromTrace(model, bucket string, elig, rej []replayRouteCandidate, buckets []replayRouteBucket) string {
	m := strings.TrimSpace(model)
	b := strings.TrimSpace(bucket)
	bucketFam := make(map[string]string, len(buckets))
	for _, bkt := range buckets {
		if bkt.BucketID != "" && bkt.Family != "" {
			bucketFam[strings.ToLower(strings.TrimSpace(bkt.BucketID))] = strings.ToLower(strings.TrimSpace(bkt.Family))
		}
	}
	if m != "" {
		for _, list := range [][]replayRouteCandidate{elig, rej} {
			for _, c := range list {
				if strings.EqualFold(c.ModelEnum, m) || strings.EqualFold(c.ModelLabel, m) || strings.EqualFold(c.Alias, m) {
					if fam := strings.ToLower(strings.TrimSpace(c.Family)); fam != "" {
						return fam
					}
					if f, ok := bucketFam[strings.ToLower(strings.TrimSpace(c.BucketID))]; ok {
						return f
					}
				}
			}
		}
	}
	if b != "" {
		if f, ok := bucketFam[strings.ToLower(b)]; ok {
			return f
		}
	}
	combined := strings.ToLower(m + " " + b)
	switch {
	case strings.Contains(combined, "google") || strings.Contains(combined, "gemini") || strings.Contains(combined, "flash") || strings.Contains(combined, "pro"):
		return "google"
	case strings.Contains(combined, "anthropic") || strings.Contains(combined, "claude") || strings.Contains(combined, "opus") || strings.Contains(combined, "sonnet") || strings.Contains(combined, "haiku") || strings.Contains(combined, "3p"):
		return "anthropic"
	case strings.Contains(combined, "openai") || strings.Contains(combined, "gpt") || strings.Contains(combined, "codex"):
		return "openai"
	case strings.Contains(combined, "xai") || strings.Contains(combined, "grok"):
		return "xai"
	default:
		return ""
	}
}

func classifyE1TraceCohort(
	tr decisions.RouteTrace,
	flags replayRouteFlags,
	trial *decisions.TaperTrial,
	futureDone bool,
	elig, rej []replayRouteCandidate,
	buckets []replayRouteBucket,
) (cohort string, protReason string) {
	role := strings.ToLower(strings.TrimSpace(tr.Role))
	if role != "" && role != "worker" {
		return "protected", "non_worker_role"
	}
	if tr.ReadOnly {
		return "protected", "read_only"
	}
	rfReason := strings.ToLower(strings.TrimSpace(tr.RankFloorReason))
	if rfReason == "hard_pinned" {
		return "protected", "hard_pinned"
	}
	tier := strings.ToLower(strings.TrimSpace(tr.DeclaredCostTier))
	if tier != "standard" {
		if tier == "" {
			return "protected", "missing_cost_tier"
		}
		return "protected", "cost_tier_" + tier
	}
	if tr.Generation > 1 || strings.Contains(rfReason, "rework") {
		return "protected", "generation_gt_1_or_rework"
	}
	// Only treat trial rework/rejection as a pre-decision protection signal if an
	// earlier trial completed strictly at or before this trace's decision timestamp
	// (never condition cohort assignment on post-treatment outcomes).
	if trial != nil && !futureDone && !trial.CompletedAt.IsZero() &&
		trial.CompletedAt.UTC().UnixNano() <= tr.CreatedAtNs &&
		(trial.ReworkCount > 0 || !trial.Accepted) {
		return "protected", "prior_attempt_rework"
	}
	if strings.Contains(rfReason, "strict") {
		return "protected", "strict_cross_family"
	}
	for _, list := range [][]replayRouteCandidate{elig, rej} {
		for _, c := range list {
			if isFlashNextCandidate(c) && c.StrictFamilyBlocked {
				return "protected", "strict_cross_family"
			}
		}
	}
	if flags.StrictCrossFamily {
		curModel := nonEmpty(strings.TrimSpace(tr.CurrentModel), strings.TrimSpace(tr.BaselineModel))
		curBucket := ""
		if strings.TrimSpace(tr.CurrentModel) == "" {
			curBucket = strings.TrimSpace(tr.BaselineBucket)
		}
		curFam := inferModelFamilyFromTrace(curModel, curBucket, elig, rej, buckets)
		if curFam != "" && curFam != "google" && curFam != "gemini" {
			return "protected", "strict_cross_family"
		}
	}
	if tr.GraphDifficultyPrior >= 1 {
		return "protected", "graph_difficulty_prior"
	}
	if tr.OwnedPathsCount > placement.DefaultPhase2MaxOwnedPaths {
		return "protected", fmt.Sprintf("owned_paths_gt_%d", placement.DefaultPhase2MaxOwnedPaths)
	}
	if tr.DistinctPkgs > placement.DefaultPhase2MaxPkgs {
		return "protected", fmt.Sprintf("distinct_pkgs_gt_%d", placement.DefaultPhase2MaxPkgs)
	}
	preProf := strings.ToLower(strings.TrimSpace(tr.PreArbiterProfile))
	if preProf != "" && preProf != "standard" && !strings.Contains(preProf, "fast_standard") {
		return "protected", "start_v2_" + preProf
	}
	for _, kw := range []string{"no_width_downgrade", "critical_cut_vertex", "tech_signal", "near_reset", "multi_file_concurrency"} {
		if strings.Contains(rfReason, kw) {
			return "protected", rfReason
		}
	}
	if complexitySignalsProtected(rfReason) {
		return "protected", rfReason
	}
	return "eligible", ""
}

// complexitySignalsProtected fails closed for bare "complexity_signals" or any
// complexity signal outside the Phase 2 E1 bounded size envelope (owned_paths<=6,
// multi_pkg<=4, zero signal:*/ddp:*/downstream:*/cost_tier:*). Allowing bounded
// size-only control traces in the eligible cohort prevents control-vs-treatment
// selection bias when E1 treatment replaces that floor with phase2_e1_flash_surplus_retained.
func complexitySignalsProtected(rfReason string) bool {
	if !strings.Contains(rfReason, "complexity_signals") {
		return false
	}
	idx := strings.Index(rfReason, "complexity_signals:")
	if idx < 0 {
		return true
	}
	rest := strings.TrimSpace(rfReason[idx+len("complexity_signals:"):])
	if rest == "" {
		return true
	}
	for _, tok := range strings.Split(rest, ",") {
		tok = strings.TrimSpace(tok)
		if tok == "" {
			continue
		}
		if strings.HasPrefix(tok, "owned_paths:") {
			n, err := strconv.Atoi(strings.TrimPrefix(tok, "owned_paths:"))
			if err != nil || n > placement.DefaultPhase2MaxOwnedPaths {
				return true
			}
			continue
		}
		if strings.HasPrefix(tok, "multi_pkg:") {
			n, err := strconv.Atoi(strings.TrimPrefix(tok, "multi_pkg:"))
			if err != nil || n > placement.DefaultPhase2MaxPkgs {
				return true
			}
			continue
		}
		return true
	}
	return false
}

func buildE1CohortReadout(d *replayData) E1CohortReadout {
	readout := E1CohortReadout{
		TotalTraces: len(d.RouteTraces),
		Control:     E1CanaryArmStats{Arm: placement.Phase2WindowArmControl},
		Treatment:   E1CanaryArmStats{Arm: placement.Phase2WindowArmTreatment},
		Eligible:    E1CohortStats{Cohort: "eligible"},
		Protected:   E1CohortStats{Cohort: "protected"},
	}

	isResolvedTrial := func(tt decisions.TaperTrial) bool {
		return !tt.CompletedAt.IsZero() && tt.OutcomeStatus != "" && tt.OutcomeStatus != "pending"
	}
	trialByTask := make(map[string]decisions.TaperTrial, len(d.TaperTrials))
	for _, tt := range d.TaperTrials {
		if tt.SwarmID == "" || tt.TaskName == "" {
			continue
		}
		key := tt.SwarmID + ":" + tt.TaskName
		prev, ok := trialByTask[key]
		if !ok {
			trialByTask[key] = tt
			continue
		}
		ttResolved := isResolvedTrial(tt)
		prevResolved := isResolvedTrial(prev)
		switch {
		case ttResolved && !prevResolved:
			trialByTask[key] = tt
		case !ttResolved && prevResolved:
			// Never overwrite a completed <= cutoff trial with a later pending/masked retry.
		case tt.CreatedAt.After(prev.CreatedAt):
			trialByTask[key] = tt
		}
	}
	taskByKey := make(map[string]replaySwarmTask, len(d.SwarmTasks))
	maxGenByTask := make(map[string]uint64, len(d.SwarmTasks))
	for _, st := range d.SwarmTasks {
		if st.SwarmID == "" || st.TaskName == "" {
			continue
		}
		key := st.SwarmID + ":" + st.TaskName
		taskByKey[key] = st
		if !st.InFlightCut && !d.FutureTaskDone[key] && st.Generation > maxGenByTask[key] {
			maxGenByTask[key] = st.Generation
		}
	}

	type taskSegSummary struct {
		wtuSum      float64
		validWTUSeg int
		callsSum    int
		validCalls  int
	}
	segByTask := make(map[string]taskSegSummary)
	for _, seg := range d.UsageSegments {
		if seg.SwarmID == "" || seg.TaskName == "" || seg.InvalidityReason != "" {
			continue
		}
		rg := strings.ToLower(strings.TrimSpace(seg.RoleGroup))
		if rg != "" && rg != "worker" {
			continue
		}
		key := seg.SwarmID + ":" + seg.TaskName
		s := segByTask[key]
		if seg.WTUValid {
			s.wtuSum += seg.WTUEst
			s.validWTUSeg++
		}
		if seg.CallsValid {
			s.callsSum += seg.ModelCalls
			s.validCalls++
		}
		segByTask[key] = s
	}

	type canaryUnit struct {
		firstTraceRec     decisions.RouteTrace
		arm               string
		taskKey           string
		decisionID        string
		outcomeStatus     string
		outcomeDecisionID string
		generation        uint64
		resolved          bool
		accepted          bool
		gen1Accepted      bool
		rework            bool
	}
	canaryUnits := map[string]map[string]*canaryUnit{
		placement.Phase2WindowArmControl:   make(map[string]*canaryUnit),
		placement.Phase2WindowArmTreatment: make(map[string]*canaryUnit),
	}
	protCounts := make(map[string]int)
	expSet := make(map[string]bool)

	for _, tr := range d.RouteTraces {
		var flags replayRouteFlags
		if strings.TrimSpace(tr.ResolvedFlagsJSON) != "" {
			_ = json.Unmarshal([]byte(tr.ResolvedFlagsJSON), &flags)
		}
		var (
			elig    []replayRouteCandidate
			rej     []replayRouteCandidate
			buckets []replayRouteBucket
		)
		if strings.TrimSpace(tr.EligibleCandidatesJSON) != "" {
			_ = json.Unmarshal([]byte(tr.EligibleCandidatesJSON), &elig)
		}
		if strings.TrimSpace(tr.RejectedCandidatesJSON) != "" {
			_ = json.Unmarshal([]byte(tr.RejectedCandidatesJSON), &rej)
		}
		if strings.TrimSpace(tr.BucketsJSON) != "" {
			_ = json.Unmarshal([]byte(tr.BucketsJSON), &buckets)
		}

		taskKey := ""
		if tr.SwarmID != "" && tr.TaskName != "" {
			taskKey = tr.SwarmID + ":" + tr.TaskName
			if tr.Generation > maxGenByTask[taskKey] {
				maxGenByTask[taskKey] = tr.Generation
			}
		}
		futureDone := taskKey != "" && d.FutureTaskDone[taskKey]
		var trialPtr *decisions.TaperTrial
		if taskKey != "" {
			if tt, ok := trialByTask[taskKey]; ok {
				trialPtr = &tt
			}
		}

		cohort, protReason := classifyE1TraceCohort(tr, flags, trialPtr, futureDone, elig, rej, buckets)
		p2Mode := strings.ToLower(strings.TrimSpace(flags.Phase2WindowMode))
		p2ExpID := nonEmpty(strings.TrimSpace(flags.Phase2ExperimentID), strings.TrimSpace(tr.ExperimentID))
		p2Arm := strings.ToLower(nonEmpty(strings.TrimSpace(flags.Phase2AssignedArm), strings.TrimSpace(tr.AssignedArm)))
		isCanary := p2Mode == placement.Phase2WindowModeCanary ||
			strings.EqualFold(p2ExpID, placement.DefaultPhase2FlashNextLiftExperimentID) ||
			strings.Contains(strings.ToLower(p2ExpID), "flash-next-lift")
		e1Granted := flags.Phase2E1ReliefGranted ||
			strings.EqualFold(strings.TrimSpace(tr.RankFloorReason), placement.Phase2E1RankFloorReason)

		if isCanary {
			readout.CanaryTraces++
			readout.CanaryDataPresent = true
			if flags.Phase2CanaryPct > readout.MaxCanaryPct {
				readout.MaxCanaryPct = flags.Phase2CanaryPct
			}
			if p2ExpID != "" {
				expSet[p2ExpID] = true
			}
		} else if e1Granted {
			readout.NonCanaryE1Leaks++
		}

		var cs *E1CohortStats
		if cohort == "eligible" {
			cs = &readout.Eligible
		} else {
			cs = &readout.Protected
			protCounts[protReason]++
			if e1Granted {
				readout.ProtectedE1Leaks++
			}
		}
		cs.Traces++
		if isCanary {
			cs.CanaryTraces++
		}
		if e1Granted {
			cs.E1ReliefGrantedCount++
		}
		baseIsFlash := isFlashNextRouteChoice(tr.BaselineModel, tr.BaselineBucket, elig, rej)
		if baseIsFlash {
			cs.BaselineFlashNextCount++
		}
		shadowModel, shadowBucket := tr.BaselineModel, tr.BaselineBucket
		if tr.ShadowDiffers && (strings.TrimSpace(tr.ShadowModel) != "" || strings.TrimSpace(tr.ShadowBucket) != "") {
			shadowModel, shadowBucket = tr.ShadowModel, tr.ShadowBucket
		}
		if isFlashNextRouteChoice(shadowModel, shadowBucket, elig, rej) {
			cs.ShadowFlashNextCount++
		}
		fcKnown := strings.TrimSpace(tr.FirstCallModel) != "" || strings.TrimSpace(tr.FirstCallBucket) != ""
		fcIsFlash := fcKnown && isFlashNextRouteChoice(tr.FirstCallModel, tr.FirstCallBucket, elig, rej)
		if fcKnown {
			cs.FirstCallKnownCount++
			if fcIsFlash {
				cs.FirstCallFlashNextCount++
			}
		}

		if p2Arm == placement.Phase2WindowArmControl && e1Granted {
			readout.ControlE1Leaks++
		}

		if isCanary && cohort == "eligible" && (p2Arm == placement.Phase2WindowArmControl || p2Arm == placement.Phase2WindowArmTreatment) {
			var armStats *E1CanaryArmStats
			if p2Arm == placement.Phase2WindowArmControl {
				readout.ControlTraces++
				armStats = &readout.Control
			} else {
				readout.TreatmentTraces++
				armStats = &readout.Treatment
			}
			armStats.Traces++
			if e1Granted {
				armStats.E1ReliefGrantedCount++
			}
			if baseIsFlash {
				armStats.BaselineFlashNextCount++
			}
			if fcKnown {
				armStats.FirstCallKnownCount++
				if fcIsFlash {
					armStats.FirstCallFlashNextCount++
				}
			}

			unitKey := taskKey
			if unitKey == "" {
				unitKey = "decision:" + tr.DecisionID
			}
			u := canaryUnits[p2Arm][unitKey]
			if u == nil {
				u = &canaryUnit{
					firstTraceRec:     tr,
					arm:               p2Arm,
					taskKey:           taskKey,
					decisionID:        tr.DecisionID,
					outcomeStatus:     strings.TrimSpace(tr.OutcomeStatus),
					outcomeDecisionID: tr.DecisionID,
					generation:        tr.Generation,
				}
				canaryUnits[p2Arm][unitKey] = u
			} else {
				if tr.Generation > u.generation {
					u.generation = tr.Generation
				}
				if s := strings.TrimSpace(tr.OutcomeStatus); s != "" {
					u.outcomeStatus = s
					u.outcomeDecisionID = tr.DecisionID
				} else if jo, ok := d.JevOutcomes[tr.DecisionID]; ok && jo.HasSuccess {
					u.outcomeDecisionID = tr.DecisionID
				}
			}
		}
	}

	finalizeCohort := func(cs *E1CohortStats) {
		if cs.Traces > 0 {
			cs.BaselineFlashNextSharePct = pctOf(cs.BaselineFlashNextCount, cs.Traces)
			cs.ShadowFlashNextSharePct = pctOf(cs.ShadowFlashNextCount, cs.Traces)
			cs.E1ReliefGrantedPct = pctOf(cs.E1ReliefGrantedCount, cs.Traces)
		}
		if cs.FirstCallKnownCount > 0 {
			cs.FirstCallFlashNextSharePct = pctOf(cs.FirstCallFlashNextCount, cs.FirstCallKnownCount)
			cs.FirstCallVsBaselineDeltaPct = cs.FirstCallFlashNextSharePct - cs.BaselineFlashNextSharePct
		}
	}
	finalizeCohort(&readout.Eligible)
	finalizeCohort(&readout.Protected)

	if len(protCounts) > 0 {
		reasons := make([]string, 0, len(protCounts))
		for r := range protCounts {
			reasons = append(reasons, r)
		}
		sort.Slice(reasons, func(i, j int) bool {
			if protCounts[reasons[i]] != protCounts[reasons[j]] {
				return protCounts[reasons[i]] > protCounts[reasons[j]]
			}
			return reasons[i] < reasons[j]
		})
		for _, r := range reasons {
			readout.ProtectionBreakdown = append(readout.ProtectionBreakdown, E1ProtectionReasonCount{
				Reason: r,
				Count:  protCounts[r],
			})
		}
	}
	if len(expSet) > 0 {
		for id := range expSet {
			readout.ExperimentIDs = append(readout.ExperimentIDs, id)
		}
		sort.Strings(readout.ExperimentIDs)
	}

	// Resolve task-level outcomes, rework, WTU, and calls for control & treatment arms (strictly <= cutoff).
	for _, armName := range []string{placement.Phase2WindowArmControl, placement.Phase2WindowArmTreatment} {
		var armStats *E1CanaryArmStats
		if armName == placement.Phase2WindowArmControl {
			armStats = &readout.Control
		} else {
			armStats = &readout.Treatment
		}
		units := canaryUnits[armName]
		unitKeys := make([]string, 0, len(units))
		for k := range units {
			unitKeys = append(unitKeys, k)
		}
		sort.Strings(unitKeys)
		armStats.UniqueTasks = len(unitKeys)

		for _, uk := range unitKeys {
			u := units[uk]
			effGen := u.generation
			if u.taskKey != "" {
				if mg := maxGenByTask[u.taskKey]; mg > effGen {
					effGen = mg
				}
			}
			futureDone := u.taskKey != "" && d.FutureTaskDone[u.taskKey]
			if u.taskKey != "" && !futureDone {
				if tt, ok := trialByTask[u.taskKey]; ok && isResolvedTrial(tt) {
					u.resolved = true
					u.accepted = tt.Accepted || strings.EqualFold(tt.OutcomeStatus, "accepted")
					u.gen1Accepted = tt.Gen1Accepted && effGen <= 1
					u.rework = tt.ReworkCount > 0 || tt.DissentCount > 0 || effGen > 1 || strings.EqualFold(tt.OutcomeStatus, "rejected")
				}
			}
			if !u.resolved && u.taskKey != "" && !futureDone {
				if st, ok := taskByKey[u.taskKey]; ok && !st.InFlightCut && isTerminalSwarmTaskStatus(st.Status) {
					low := strings.ToLower(strings.TrimSpace(st.Status))
					if low == "accepted" || low == "completed" || low == "rejected" || low == "failed" {
						u.resolved = true
						u.accepted = low == "accepted" || low == "completed"
						u.gen1Accepted = u.accepted && effGen <= 1
						u.rework = low == "rejected" || effGen > 1
					}
				}
			}
			if !u.resolved && !futureDone {
				low := strings.ToLower(strings.TrimSpace(u.outcomeStatus))
				if low == "accepted" || low == "completed" || low == "rejected" || low == "failed" {
					u.resolved = true
					u.accepted = low == "accepted" || low == "completed"
					u.gen1Accepted = u.accepted && effGen <= 1
					u.rework = low == "rejected" || effGen > 1
				} else if jo, ok := d.JevOutcomes[nonEmpty(u.outcomeDecisionID, u.decisionID)]; ok && jo.HasSuccess {
					u.resolved = true
					u.accepted = jo.OutcomeSuccess
					u.gen1Accepted = jo.OutcomeSuccess && effGen <= 1
					u.rework = !jo.OutcomeSuccess || effGen > 1
				}
			}

			if u.resolved {
				armStats.ResolvedOutcomes++
				if u.accepted {
					armStats.AcceptedTasks++
				}
				if u.gen1Accepted {
					armStats.Gen1AcceptedTasks++
				}
				if u.rework {
					armStats.ReworkTasks++
				}
			} else {
				armStats.PendingOrMaskedOutcomes++
			}

			if u.taskKey != "" {
				if ss, ok := segByTask[u.taskKey]; ok {
					if ss.validWTUSeg > 0 {
						armStats.TasksWithWTU++
						armStats.ValidWTUSegments += ss.validWTUSeg
						armStats.TotalWTUEst += ss.wtuSum
					}
					if ss.validCalls > 0 {
						armStats.TasksWithCalls++
						armStats.TotalModelCalls += ss.callsSum
					}
				}
			}
		}

		if armStats.Traces > 0 {
			armStats.BaselineFlashNextSharePct = pctOf(armStats.BaselineFlashNextCount, armStats.Traces)
		}
		if armStats.FirstCallKnownCount > 0 {
			armStats.FirstCallFlashNextSharePct = pctOf(armStats.FirstCallFlashNextCount, armStats.FirstCallKnownCount)
			armStats.FirstCallVsBaselineDeltaPct = armStats.FirstCallFlashNextSharePct - armStats.BaselineFlashNextSharePct
		}
		if armStats.ResolvedOutcomes > 0 {
			armStats.AcceptanceKnown = true
			armStats.AcceptanceRatePct = pctOf(armStats.AcceptedTasks, armStats.ResolvedOutcomes)
			armStats.Gen1AcceptanceRatePct = pctOf(armStats.Gen1AcceptedTasks, armStats.ResolvedOutcomes)
			armStats.ReworkRatePct = pctOf(armStats.ReworkTasks, armStats.ResolvedOutcomes)
		}
		if armStats.TasksWithWTU > 0 {
			armStats.WTUKnown = true
			armStats.MeanWTUPerTask = armStats.TotalWTUEst / float64(armStats.TasksWithWTU)
		}
		if armStats.TasksWithCalls > 0 {
			armStats.MeanCallsPerTask = float64(armStats.TotalModelCalls) / float64(armStats.TasksWithCalls)
		}
	}

	// Control vs Treatment deltas.
	if readout.Control.FirstCallKnownCount > 0 && readout.Treatment.FirstCallKnownCount > 0 {
		readout.Deltas.FirstCallDeltaKnown = true
		readout.Deltas.FlashNextFirstCallShareDeltaPct = readout.Treatment.FirstCallFlashNextSharePct - readout.Control.FirstCallFlashNextSharePct
	}
	if readout.Control.AcceptanceKnown && readout.Treatment.AcceptanceKnown {
		readout.Deltas.AcceptanceDeltaKnown = true
		readout.Deltas.ReworkDeltaKnown = true
		readout.Deltas.AcceptanceRateDeltaPct = readout.Treatment.AcceptanceRatePct - readout.Control.AcceptanceRatePct
		readout.Deltas.Gen1AcceptanceRateDeltaPct = readout.Treatment.Gen1AcceptanceRatePct - readout.Control.Gen1AcceptanceRatePct
		readout.Deltas.ReworkRateDeltaPct = readout.Treatment.ReworkRatePct - readout.Control.ReworkRatePct
	}
	if readout.Control.WTUKnown && readout.Treatment.WTUKnown {
		readout.Deltas.WTUDeltaKnown = true
		readout.Deltas.MeanWTUPerTaskDelta = readout.Treatment.MeanWTUPerTask - readout.Control.MeanWTUPerTask
		if readout.Control.MeanWTUPerTask > 0 {
			readout.Deltas.MeanWTUPerTaskDeltaPct = 100.0 * readout.Deltas.MeanWTUPerTaskDelta / readout.Control.MeanWTUPerTask
		}
	}
	if readout.Control.TasksWithCalls > 0 && readout.Treatment.TasksWithCalls > 0 {
		readout.Deltas.MeanCallsPerTaskDelta = readout.Treatment.MeanCallsPerTask - readout.Control.MeanCallsPerTask
	}

	// Explicit E1 Pass/Stop gates.
	var gates []E1PassStopGate
	addE1Gate := func(name, status, detail string) {
		gates = append(gates, E1PassStopGate{Name: name, Status: status, Detail: detail})
	}

	// Gate 1: Canary cap <= 50% and zero protected/control/non-canary leakage.
	switch {
	case readout.MaxCanaryPct > 50 || readout.ProtectedE1Leaks > 0 || readout.ControlE1Leaks > 0 || readout.NonCanaryE1Leaks > 0:
		addE1Gate("canary_cap_and_isolation", E1GateStop,
			fmt.Sprintf("safety violation: max_canary_pct=%d (cap=50), protected_e1_leaks=%d, control_e1_leaks=%d, non_canary_e1_leaks=%d",
				readout.MaxCanaryPct, readout.ProtectedE1Leaks, readout.ControlE1Leaks, readout.NonCanaryE1Leaks))
	case !readout.CanaryDataPresent:
		addE1Gate("canary_cap_and_isolation", E1GateInsufficientData,
			"0 Phase 2 E1 canary traces recorded at cutoff")
	default:
		addE1Gate("canary_cap_and_isolation", E1GatePass,
			fmt.Sprintf("max_canary_pct=%d%% <= 50%% cap; protected_e1_leaks=0; control_e1_leaks=0; non_canary_e1_leaks=0", readout.MaxCanaryPct))
	}

	// Gate 2: Flash Next first-call share lift in E1-eligible cohort.
	switch {
	case !readout.Deltas.FirstCallDeltaKnown:
		addE1Gate("flash_next_first_call_lift", E1GateInsufficientData,
			fmt.Sprintf("first-call observations missing in one or both arms (control=%d, treatment=%d)",
				readout.Control.FirstCallKnownCount, readout.Treatment.FirstCallKnownCount))
	case readout.Treatment.E1ReliefGrantedCount > 0 && readout.Deltas.FlashNextFirstCallShareDeltaPct < -1e-9:
		addE1Gate("flash_next_first_call_lift", E1GateStop,
			fmt.Sprintf("treatment Flash Next first-call share %.2f%% regressed below control %.2f%% despite %d E1 relief grants",
				readout.Treatment.FirstCallFlashNextSharePct, readout.Control.FirstCallFlashNextSharePct, readout.Treatment.E1ReliefGrantedCount))
	case readout.Control.FirstCallKnownCount < e1MinCanaryOutcomesPerArm || readout.Treatment.FirstCallKnownCount < e1MinCanaryOutcomesPerArm:
		addE1Gate("flash_next_first_call_lift", E1GateInsufficientData,
			fmt.Sprintf("canary sample below %d/arm threshold (control=%d, treatment=%d, delta=%+.2fpp)",
				e1MinCanaryOutcomesPerArm, readout.Control.FirstCallKnownCount, readout.Treatment.FirstCallKnownCount,
				readout.Deltas.FlashNextFirstCallShareDeltaPct))
	case readout.Deltas.FlashNextFirstCallShareDeltaPct <= 0 && readout.Treatment.E1ReliefGrantedCount == 0:
		addE1Gate("flash_next_first_call_lift", E1GateInsufficientData,
			fmt.Sprintf("0 E1 relief grants occurred yet across %d treatment traces (control=%.2f%%, treatment=%.2f%%)",
				readout.Treatment.Traces, readout.Control.FirstCallFlashNextSharePct, readout.Treatment.FirstCallFlashNextSharePct))
	default:
		addE1Gate("flash_next_first_call_lift", E1GatePass,
			fmt.Sprintf("treatment Flash Next first-call share %.2f%% vs control %.2f%% (%+.2fpp, e1_grants=%d)",
				readout.Treatment.FirstCallFlashNextSharePct, readout.Control.FirstCallFlashNextSharePct,
				readout.Deltas.FlashNextFirstCallShareDeltaPct, readout.Treatment.E1ReliefGrantedCount))
	}

	// Gate 3: Acceptance & Rework regression stop guard.
	switch {
	case !readout.Deltas.AcceptanceDeltaKnown:
		addE1Gate("acceptance_and_rework_guard", E1GateInsufficientData,
			fmt.Sprintf("resolved pre-cutoff outcomes incomplete (control=%d, treatment=%d)",
				readout.Control.ResolvedOutcomes, readout.Treatment.ResolvedOutcomes))
	case readout.Control.ResolvedOutcomes >= e1MinCanaryOutcomesPerArm &&
		readout.Treatment.ResolvedOutcomes >= e1MinCanaryOutcomesPerArm &&
		(readout.Deltas.AcceptanceRateDeltaPct < -e1MaxAcceptDropPct || readout.Deltas.ReworkRateDeltaPct > e1MaxReworkSpikePct):
		addE1Gate("acceptance_and_rework_guard", E1GateStop,
			fmt.Sprintf("quality regression exceeds stop threshold: accept_delta=%+.2fpp (limit -%.1fpp), rework_delta=%+.2fpp (limit +%.1fpp)",
				readout.Deltas.AcceptanceRateDeltaPct, e1MaxAcceptDropPct, readout.Deltas.ReworkRateDeltaPct, e1MaxReworkSpikePct))
	case readout.Control.ResolvedOutcomes < e1MinCanaryOutcomesPerArm || readout.Treatment.ResolvedOutcomes < e1MinCanaryOutcomesPerArm:
		addE1Gate("acceptance_and_rework_guard", E1GateInsufficientData,
			fmt.Sprintf("resolved outcomes below %d/arm threshold (control=%d accept=%.2f%%, treatment=%d accept=%.2f%%)",
				e1MinCanaryOutcomesPerArm, readout.Control.ResolvedOutcomes, readout.Control.AcceptanceRatePct,
				readout.Treatment.ResolvedOutcomes, readout.Treatment.AcceptanceRatePct))
	default:
		addE1Gate("acceptance_and_rework_guard", E1GatePass,
			fmt.Sprintf("acceptance=%.2f%% vs %.2f%% (%+.2fpp), rework=%.2f%% vs %.2f%% (%+.2fpp) within stop bounds",
				readout.Treatment.AcceptanceRatePct, readout.Control.AcceptanceRatePct, readout.Deltas.AcceptanceRateDeltaPct,
				readout.Treatment.ReworkRatePct, readout.Control.ReworkRatePct, readout.Deltas.ReworkRateDeltaPct))
	}

	// Gate 4: WTU non-regression guard.
	switch {
	case !readout.Deltas.WTUDeltaKnown:
		addE1Gate("wtu_non_regression_guard", E1GateInsufficientData,
			fmt.Sprintf("valid WTU segments missing in one or both arms (control_tasks=%d, treatment_tasks=%d)",
				readout.Control.TasksWithWTU, readout.Treatment.TasksWithWTU))
	case readout.Control.TasksWithWTU >= e1MinCanaryOutcomesPerArm &&
		readout.Treatment.TasksWithWTU >= e1MinCanaryOutcomesPerArm &&
		((readout.Control.MeanWTUPerTask > 0 && readout.Deltas.MeanWTUPerTaskDeltaPct > e1MaxWTUSpikePct) ||
			(readout.Control.MeanWTUPerTask <= 0 && readout.Treatment.MeanWTUPerTask > 0)):
		addE1Gate("wtu_non_regression_guard", E1GateStop,
			fmt.Sprintf("treatment mean WTU/task %.3f exceeded control %.3f (%+.2f%%; stop threshold > +%.1f%%)",
				readout.Treatment.MeanWTUPerTask, readout.Control.MeanWTUPerTask,
				readout.Deltas.MeanWTUPerTaskDeltaPct, e1MaxWTUSpikePct))
	case readout.Control.TasksWithWTU < e1MinCanaryOutcomesPerArm || readout.Treatment.TasksWithWTU < e1MinCanaryOutcomesPerArm:
		addE1Gate("wtu_non_regression_guard", E1GateInsufficientData,
			fmt.Sprintf("WTU sample below %d tasks/arm threshold (control=%d mean=%.3f, treatment=%d mean=%.3f)",
				e1MinCanaryOutcomesPerArm, readout.Control.TasksWithWTU, readout.Control.MeanWTUPerTask,
				readout.Treatment.TasksWithWTU, readout.Treatment.MeanWTUPerTask))
	default:
		addE1Gate("wtu_non_regression_guard", E1GatePass,
			fmt.Sprintf("treatment mean WTU/task %.3f vs control %.3f (%+.3f, %+.2f%%) within +%.1f%% limit",
				readout.Treatment.MeanWTUPerTask, readout.Control.MeanWTUPerTask,
				readout.Deltas.MeanWTUPerTaskDelta, readout.Deltas.MeanWTUPerTaskDeltaPct, e1MaxWTUSpikePct))
	}

	readout.Gates = gates
	passN, stopN, insuffN := 0, 0, 0
	for _, g := range gates {
		switch g.Status {
		case E1GatePass:
			passN++
		case E1GateStop:
			stopN++
		case E1GateInsufficientData:
			insuffN++
		}
	}
	switch {
	case stopN > 0:
		readout.GateStatus = E1GateStop
		readout.GateSummary = fmt.Sprintf("%d E1 pass/stop gate(s) triggered STOP; halt canary expansion and roll back to mode=off", stopN)
	case insuffN > 0:
		readout.GateStatus = E1GateInsufficientData
		readout.GateSummary = fmt.Sprintf("0 STOP gates (%d PASS, %d INSUFFICIENT_DATA); awaiting >=%d canary outcomes/arm across %d eligible traces",
			passN, insuffN, e1MinCanaryOutcomesPerArm, readout.Eligible.Traces)
	default:
		readout.GateStatus = E1GatePass
		readout.GateSummary = fmt.Sprintf("all %d E1 pass/stop gates PASSED cleanly across %d control / %d treatment eligible canary traces",
			passN, readout.Control.Traces, readout.Treatment.Traces)
	}
	return readout
}

// --- Demand-shortfall uncertainty bands ---

func buildDemandUncertaintyBands(d *replayData, cutoffUTC time.Time) ([]DemandUncertaintyBand, []UnknownFieldMask) {
	// 1. Derive historical placement.WorkClassStats strictly from pre-cutoff valid segments (or trials).
	workStats, basis := deriveHistoricalWorkClassStats(d)

	// 2. Determine latest pre-cutoff queued ready count from route traces (or 0 if absent).
	queuedReady := 0
	if len(d.RouteTraces) > 0 {
		queuedReady = max(0, d.RouteTraces[len(d.RouteTraces)-1].QueueReady)
	}

	// 3. Gather latest pre-cutoff bucket state per bucket_id (preferring route trace buckets,
	//    then quota_ledger.jsonl, then burn ticks).
	type bState struct {
		resetAt     time.Time
		bucketID    string
		unit        string
		capacity    float64
		remUnits    float64
		reserve     float64
		outstanding float64
		windowHrs   float64
		tsNs        int64
	}
	latest := make(map[string]bState)
	upsert := func(st bState) {
		if st.bucketID == "" {
			return
		}
		if cur, ok := latest[st.bucketID]; !ok || st.tsNs >= cur.tsNs {
			latest[st.bucketID] = st
		}
	}

	for _, rec := range d.Ledger {
		tsNs := rec.Ts.UnixNano()
		for bid, b := range rec.Buckets {
			winHrs := placement.ResolveWindowHours(b.Period)
			resetAt := parseLedgerTimestamp(b.ResetTime, 0)
			remUnits := b.RemainingUnits
			if remUnits <= 0 && b.Capacity > 0 && b.RemainingPct > 0 {
				remUnits = b.Capacity * b.RemainingPct / 100.0
			}
			reserve := 0.0
			if b.Capacity > 0 {
				_, _, freezeFloorPct := ledgerFloorDefaults(bid, b.Family, b.Label)
				reserve = b.Capacity * freezeFloorPct / 100.0
			}
			upsert(bState{
				resetAt:   resetAt,
				bucketID:  bid,
				unit:      normalizeUnit(b.Unit),
				capacity:  b.Capacity,
				remUnits:  remUnits,
				reserve:   reserve,
				windowHrs: winHrs,
				tsNs:      tsNs,
			})
		}
	}
	for _, tr := range d.RouteTraces {
		if strings.TrimSpace(tr.BucketsJSON) == "" {
			continue
		}
		var buckets []replayRouteBucket
		if json.Unmarshal([]byte(tr.BucketsJSON), &buckets) != nil {
			continue
		}
		for _, b := range buckets {
			if b.BucketID == "" {
				continue
			}
			winHrs := b.WindowHours
			if winHrs <= 0 {
				winHrs = placement.ResolveWindowHours(b.Window)
			}
			upsert(bState{
				resetAt:     b.ResetAt,
				bucketID:    b.BucketID,
				unit:        normalizeUnit(b.Unit),
				capacity:    b.Capacity,
				remUnits:    b.RemainingUnits,
				reserve:     b.TargetReserveUnits,
				outstanding: b.OutstandingCommitUnits,
				windowHrs:   winHrs,
				tsNs:        tr.CreatedAtNs,
			})
		}
	}

	bucketIDs := make([]string, 0, len(latest))
	for bid := range latest {
		bucketIDs = append(bucketIDs, bid)
	}
	sort.Strings(bucketIDs)

	var (
		out         []DemandUncertaintyBand
		maskedCount int
	)
	for _, bid := range bucketIDs {
		st := latest[bid]
		hrsLeft := st.windowHrs
		if !st.resetAt.IsZero() {
			hrsLeft = max(0.0, min(st.windowHrs, st.resetAt.Sub(cutoffUTC).Hours()))
		}
		spendable := max(0.0, st.remUnits-st.reserve-st.outstanding)
		band := DemandUncertaintyBand{
			BucketID:               st.bucketID,
			Unit:                   st.unit,
			DataBasis:              basis,
			ResetAtUTC:             formatTimeUTC(st.resetAt),
			Capacity:               st.capacity,
			RemainingUnits:         st.remUnits,
			TargetReserveUnits:     st.reserve,
			OutstandingCommitUnits: st.outstanding,
			SpendableUnits:         spendable,
			HoursToReset:           hrsLeft,
			QueuedReadyTasks:       queuedReady,
			WorkClassCount:         len(workStats),
		}
		if !strings.EqualFold(st.unit, "calls") {
			band.ForecastMasked = true
			band.ForecastMaskReason = "non_calls_unit_no_cross_unit_comparison"
			maskedCount++
			out = append(out, band)
			continue
		}
		fc := placement.EstimateDemandForecast(
			hrsLeft,
			queuedReady,
			workStats,
			defaultEstCallsPerTask,
			defaultEstCallsPerTask*2.0,
		)
		band.DemandCallsLow = fc.NaturalCallsLow
		band.DemandCallsMid = fc.NaturalCallsMid
		band.DemandCallsHigh = fc.NaturalCallsHigh
		band.PooledFallback = fc.PooledFallback
		if fc.PooledFallback && band.DataBasis == "measured_segments" {
			band.DataBasis = "pooled_fallback"
		}
		band.ShortfallLow = max(0.0, fc.NaturalCallsLow-spendable)
		band.ShortfallMid = max(0.0, fc.NaturalCallsMid-spendable)
		band.ShortfallHigh = max(0.0, fc.NaturalCallsHigh-spendable)
		band.StrandedLow = max(0.0, spendable-fc.NaturalCallsHigh)
		band.StrandedMid = max(0.0, spendable-fc.NaturalCallsMid)
		band.StrandedHigh = max(0.0, spendable-fc.NaturalCallsLow)
		out = append(out, band)
	}

	var masks []UnknownFieldMask
	if maskedCount > 0 {
		masks = append(masks, UnknownFieldMask{
			Domain:       "demand_forecast",
			Field:        "calls_uncertainty_band",
			Reason:       "non_calls_unit_no_cross_unit_comparison",
			MissingCount: maskedCount,
			TotalCount:   len(out),
			MissingPct:   pctOf(maskedCount, len(out)),
		})
	}
	return out, masks
}

func deriveHistoricalWorkClassStats(d *replayData) ([]placement.WorkClassStats, string) {
	byClass := make(map[string][]float64)
	var minNs, maxNs int64
	bump := func(ns int64) {
		if ns <= 0 {
			return
		}
		if minNs == 0 || ns < minNs {
			minNs = ns
		}
		if ns > maxNs {
			maxNs = ns
		}
	}

	// Prefer valid calls-unit usage segments.
	for _, seg := range d.UsageSegments {
		if seg.InvalidityReason != "" || !strings.EqualFold(seg.Unit, "calls") || !seg.CallsValid || seg.ModelCalls <= 0 {
			continue
		}
		cls := nonEmpty(strings.TrimSpace(seg.RoleGroup), "worker")
		byClass[cls] = append(byClass[cls], float64(seg.ModelCalls))
		bump(seg.StartedAtNs)
		bump(seg.EndedAtNs)
	}
	basis := "measured_segments"

	// Fallback to completed taper trials with positive model calls when no call segments exist.
	if len(byClass) == 0 {
		for _, tr := range d.TaperTrials {
			if strings.EqualFold(strings.TrimSpace(tr.OutcomeStatus), "pending") || tr.TotalModelCalls <= 0 {
				continue
			}
			if completed, _, _ := normalizeReplayTrialOutcome(tr); !completed {
				continue
			}
			cls := nonEmpty(strings.TrimSpace(tr.Category), "model_tier")
			byClass[cls] = append(byClass[cls], float64(tr.TotalModelCalls))
			if !tr.CreatedAt.IsZero() {
				bump(tr.CreatedAt.UnixNano())
			}
			if !tr.CompletedAt.IsZero() {
				bump(tr.CompletedAt.UnixNano())
			}
		}
		if len(byClass) > 0 {
			basis = "measured_trials"
		} else {
			basis = "pooled_fallback"
		}
	}

	spanHrs := 1.0
	if maxNs > minNs {
		spanHrs = max(1.0, float64(maxNs-minNs)/float64(time.Hour))
	}

	keys := make([]string, 0, len(byClass))
	for k := range byClass {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	stats := make([]placement.WorkClassStats, 0, len(keys))
	for _, cls := range keys {
		vals := byClass[cls]
		sort.Float64s(vals)
		stats = append(stats, placement.WorkClassStats{
			WorkClass:        cls,
			MedianCalls:      quantileSorted(vals, 0.50),
			P90Calls:         quantileSorted(vals, 0.90),
			ArrivalRatePerHr: float64(len(vals)) / spanHrs,
			SampleCount:      len(vals),
		})
	}
	return stats, basis
}

func quantileSorted(sorted []float64, q float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if n == 1 {
		return sorted[0]
	}
	idx := int(math.Ceil(q*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return sorted[idx]
}

// --- Unknown mask & Phase 1 Go/No-Go Scorecard ---

func buildUnknownMaskReport(cfg Config, d *replayData) UnknownMaskReport {
	var missingInputs []string
	if strings.TrimSpace(cfg.DecisionsDBPath) == "" {
		missingInputs = append(missingInputs, "decisions_db")
	}
	if strings.TrimSpace(cfg.QuotaLedgerPath) == "" {
		missingInputs = append(missingInputs, "quota_ledger_jsonl")
	}
	if len(d.SwarmDBPaths) == 0 {
		missingInputs = append(missingInputs, "swarm_dbs")
	}
	sort.Strings(missingInputs)

	missingTables := slices.Clone(d.MissingTables)
	sort.Strings(missingTables)

	maskedFields := slices.Clone(d.MaskedFields)
	sort.Slice(maskedFields, func(i, j int) bool {
		if maskedFields[i].Domain != maskedFields[j].Domain {
			return maskedFields[i].Domain < maskedFields[j].Domain
		}
		if maskedFields[i].Field != maskedFields[j].Field {
			return maskedFields[i].Field < maskedFields[j].Field
		}
		return maskedFields[i].Reason < maskedFields[j].Reason
	})

	// Compute deterministic historical completeness over the 3 input sources + 12 expected decisions tables.
	const expectedInputs = 3
	const expectedTables = 12
	presentInputs := expectedInputs - len(missingInputs)
	presentTables := 0
	if d.DecisionsLoaded {
		presentTables = max(0, expectedTables-len(missingTables))
	}
	completeness := pctOf(presentInputs+presentTables, expectedInputs+expectedTables)
	anyMasked := len(missingInputs) > 0 || len(missingTables) > 0 || len(maskedFields) > 0
	return UnknownMaskReport{
		MissingInputs:          missingInputs,
		MissingTables:          missingTables,
		MaskedFields:           maskedFields,
		HistoricalCompleteness: completeness,
		AnyMasked:              anyMasked,
	}
}

func buildPhase1Scorecard(r Report, dupEpochs, unitMismatches int) Phase1Scorecard {
	var gates []ScorecardGate
	addGate := func(name, status, detail string) {
		gates = append(gates, ScorecardGate{Name: name, Status: status, Detail: detail})
	}

	// 1. Cutoff isolation
	totalExcluded := 0
	for _, n := range r.Inputs.ExcludedAfterCutoff {
		totalExcluded += n
	}
	addGate("cutoff_isolation", GatePass,
		fmt.Sprintf("strict <= %s filter enforced (%d future records excluded)", r.CutoffUTC, totalExcluded))

	// 2. Read-only safety
	addGate("read_only_safety", GatePass,
		"all SQLite inputs opened with mode=ro and PRAGMA query_only=ON; zero input mutation")

	// 3. Window reset classification
	switch {
	case dupEpochs > 0:
		addGate("window_reset_classification", GateFail,
			fmt.Sprintf("detected %d duplicate cycle epoch keys across %d windows", dupEpochs, len(r.Windows)))
	case len(r.Windows) == 0:
		addGate("window_reset_classification", GateInsufficientData,
			"no quota windows observed at or before cutoff")
	default:
		confirmed := 0
		for _, w := range r.Windows {
			if w.Confidence == "confirmed" {
				confirmed++
			}
		}
		addGate("window_reset_classification", GatePass,
			fmt.Sprintf("%d windows classified (%d confirmed, 0 duplicate epoch keys)", len(r.Windows), confirmed))
	}

	// 4. Native-unit accounting
	switch {
	case unitMismatches > 0:
		addGate("native_unit_accounting", GateFail,
			fmt.Sprintf("detected %d bucket(s) with mixed native units (WTU vs calls)", unitMismatches))
	case len(r.NativeUsage) == 0:
		addGate("native_unit_accounting", GateInsufficientData,
			"no usage segments or burn ticks observed at or before cutoff")
	default:
		validSegs, invalidSegs := 0, 0
		for _, u := range r.NativeUsage {
			validSegs += u.ValidSegments
			invalidSegs += u.InvalidSegments
		}
		addGate("native_unit_accounting", GatePass,
			fmt.Sprintf("%d (bucket, unit) series cleanly separated (%d valid / %d invalid segments)",
				len(r.NativeUsage), validSegs, invalidSegs))
	}

	// 5. PolicyOpt separation & 21-param audit
	p := r.PolicyOpt
	switch {
	case !p.AllChecksPassed:
		addGate("policyopt_separation_and_audit", GateFail,
			fmt.Sprintf("separation=%t cost_dup_ok=%t upward_ok=%t savings_guard_ok=%t param_audit_21=%t",
				p.TaskSwitchSeparationOK, p.ZeroCostDuplicationOK, p.UpwardStartLabelingOK,
				p.MissingSavingsGuardedOK, p.ParamAudit21OK))
	case p.EligibleCompletedTrials == 0:
		addGate("policyopt_separation_and_audit", GateInsufficientData,
			fmt.Sprintf("21-param audit PASS (%d keys); 0 completed taper trials at cutoff", p.ParamAuditTotalKeys))
	default:
		addGate("policyopt_separation_and_audit", GatePass,
			fmt.Sprintf("%d task outcomes + %d switches cleanly separated (%d upward starts, 0 mislabeled, cost_delta=%.6f, 21-param audit OK)",
				p.TaskOutcomeObservations, p.SwitchObservations, p.UpwardStartSwitches, p.CostDeltaUSD))
	}

	// 6. Route trace A/A parity
	aa := r.AAParity
	switch {
	case !aa.AdjustedParityPassed:
		addGate("route_trace_aa_parity", GateFail,
			fmt.Sprintf("baseline_mismatches=%d genuine_shadow_mismatches=%d historical_p2c_t1_churn=%d across %d complete traces",
				aa.BaselineMismatches, aa.GenuineShadowMismatches, aa.HistoricalIntraBucketChurn, aa.CompleteTraces))
	case !aa.ParityPassed:
		addGate("route_trace_aa_parity", GateWarn,
			fmt.Sprintf("raw shadow parity %.2f%% (%d/%d); 100%% of %d mismatch(es) explained by historical pre-p2c_t1 intra-bucket churn (adjusted_parity=%.2f%%, genuine=0)",
				aa.ShadowReplayParityPct, aa.ShadowReplayMatches, aa.ShadowRecordedTraces,
				aa.HistoricalIntraBucketChurn, aa.AdjustedShadowReplayParityPct))
	case aa.CompleteTraces == 0:
		addGate("route_trace_aa_parity", GateInsufficientData,
			fmt.Sprintf("0 complete route traces (%d incomplete) at cutoff", aa.IncompleteTraces))
	default:
		addGate("route_trace_aa_parity", GatePass,
			fmt.Sprintf("%d/%d complete traces match baseline A/A (100%%) and %d/%d shadow replays match",
				aa.BaselineParityMatches, aa.CompleteTraces, aa.ShadowReplayMatches, aa.ShadowRecordedTraces))
	}

	// 7. Unknown mask transparency
	addGate("unknown_mask_transparency", GatePass,
		fmt.Sprintf("completeness=%.1f%% (missing_inputs=%d, missing_tables=%d, masked_fields=%d)",
			r.UnknownMask.HistoricalCompleteness, len(r.UnknownMask.MissingInputs),
			len(r.UnknownMask.MissingTables), len(r.UnknownMask.MaskedFields)))

	// 8. Demand-shortfall uncertainty bands
	bandsValid := true
	callsBands := 0
	for _, u := range r.Uncertainty {
		if u.ForecastMasked {
			continue
		}
		callsBands++
		if u.ShortfallLow > u.ShortfallMid+1e-9 || u.ShortfallMid > u.ShortfallHigh+1e-9 ||
			u.StrandedLow > u.StrandedMid+1e-9 || u.StrandedMid > u.StrandedHigh+1e-9 {
			bandsValid = false
		}
	}
	switch {
	case !bandsValid:
		addGate("demand_uncertainty_bands", GateFail, "detected non-monotonic uncertainty band ordering")
	case callsBands == 0:
		addGate("demand_uncertainty_bands", GateInsufficientData,
			fmt.Sprintf("0 calls-unit buckets available (%d non-calls buckets masked)", len(r.Uncertainty)))
	default:
		addGate("demand_uncertainty_bands", GatePass,
			fmt.Sprintf("%d calls-unit bucket uncertainty bands monotonically ordered [Low <= Mid <= High]", callsBands))
	}

	sc := Phase1Scorecard{
		Gates:              gates,
		DuplicateEpochKeys: dupEpochs,
		UnitMismatchCount:  unitMismatches,
	}
	for _, g := range gates {
		switch g.Status {
		case GatePass:
			sc.PassCount++
		case GateWarn:
			sc.WarnCount++
		case GateFail:
			sc.FailCount++
		case GateInsufficientData:
			sc.InsufficientCount++
		}
	}
	switch {
	case sc.FailCount > 0:
		sc.Verdict = VerdictNoGo
		sc.Summary = fmt.Sprintf("%d gate(s) FAILED; resolve defects before Phase 2 promotion", sc.FailCount)
	case sc.InsufficientCount > 0 || sc.WarnCount > 0:
		sc.Verdict = VerdictConditionalGo
		sc.Summary = fmt.Sprintf("0 failures (%d PASS, %d INSUFFICIENT_DATA, %d WARN); safe for Phase 1 telemetry accumulation",
			sc.PassCount, sc.InsufficientCount, sc.WarnCount)
	default:
		sc.Verdict = VerdictGo
		sc.Summary = fmt.Sprintf("all %d Phase 1 replay gates PASSED cleanly", sc.PassCount)
	}
	return sc
}

// --- Small pure helpers ---

func nonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return a
	}
	return b
}

func formatNsUTC(ns int64) string {
	if ns <= 0 {
		return ""
	}
	return time.Unix(0, ns).UTC().Format(time.RFC3339Nano)
}

func formatTimeUTC(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func pctOf(num, den int) float64 {
	if den <= 0 {
		return 0
	}
	return 100.0 * float64(num) / float64(den)
}

func escapeMD(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "|", "\\|"), "\n", " ")
}

// OutputPlan describes validated JSON/Markdown output targets prior to any write.
// Pointer-containing fields precede scalar fields for GC efficiency.
type OutputPlan struct {
	JSONPath            string
	MarkdownPath        string
	WantJSON            bool
	WantMarkdown        bool
	StdoutCarriesReport bool
	WritesAnyFile       bool
}

// ParseCutoff parses an RFC3339, RFC3339Nano, or whole-string Unix timestamp into UTC.
func ParseCutoff(raw string) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, nil
	}
	for _, layout := range []string{time.RFC3339Nano, time.RFC3339, "2006-01-02T15:04:05Z", "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	if !strings.HasPrefix(s, "+") {
		if epoch, err := strconv.ParseInt(s, 10, 64); err == nil && epoch > 0 {
			t := parseLedgerTimestamp("", epoch)
			if !t.IsZero() {
				return t.UTC(), nil
			}
		}
	}
	return time.Time{}, fmt.Errorf("replay: invalid cutoff timestamp %q (expected RFC3339 or unix epoch)", raw)
}

func canonicalizePath(p string) string {
	cleaned := filepath.Clean(p)
	abs, err := filepath.Abs(cleaned)
	if err != nil {
		return cleaned
	}
	if eval, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(eval)
	}
	dir := filepath.Dir(abs)
	base := filepath.Base(abs)
	if evalDir, err := filepath.EvalSymlinks(dir); err == nil {
		return filepath.Join(filepath.Clean(evalDir), base)
	}
	return abs
}

func sameTargetPath(a, b string) bool {
	ta, tb := strings.TrimSpace(a), strings.TrimSpace(b)
	if ta == "" || tb == "" {
		return false
	}
	if canonicalizePath(ta) == canonicalizePath(tb) {
		return true
	}
	if fiA, errA := os.Stat(ta); errA == nil {
		if fiB, errB := os.Stat(tb); errB == nil && os.SameFile(fiA, fiB) {
			return true
		}
	}
	if fiA, errA := os.Lstat(ta); errA == nil {
		if fiB, errB := os.Lstat(tb); errB == nil && os.SameFile(fiA, fiB) {
			return true
		}
	}
	return false
}

func resolveOutputPlan(format, outDir, jsonPath, mdPath string) (OutputPlan, error) {
	outDir = strings.TrimSpace(outDir)
	jsonPath = strings.TrimSpace(jsonPath)
	mdPath = strings.TrimSpace(mdPath)
	mode := strings.ToLower(strings.TrimSpace(format))
	if mode == "" {
		if outDir != "" || (jsonPath != "" && mdPath != "") {
			mode = "both"
		} else if mdPath != "" {
			mode = "markdown"
		} else {
			mode = "json"
		}
	}
	switch mode {
	case "json", "markdown", "md", "both":
	default:
		return OutputPlan{}, fmt.Errorf("replay: invalid format %q (expected json|markdown|both)", format)
	}
	wantJSON := mode == "json" || mode == "both"
	wantMD := mode == "markdown" || mode == "md" || mode == "both"

	var resolvedJSON, resolvedMD string
	if wantJSON {
		if jsonPath != "" {
			resolvedJSON = filepath.Clean(jsonPath)
		} else if outDir != "" {
			resolvedJSON = filepath.Join(filepath.Clean(outDir), "scorecard.json")
		}
	}
	if wantMD {
		if mdPath != "" {
			resolvedMD = filepath.Clean(mdPath)
		} else if outDir != "" {
			resolvedMD = filepath.Join(filepath.Clean(outDir), "scorecard.md")
		}
	}
	return OutputPlan{
		JSONPath:            resolvedJSON,
		MarkdownPath:        resolvedMD,
		WantJSON:            wantJSON,
		WantMarkdown:        wantMD,
		StdoutCarriesReport: (wantJSON && resolvedJSON == "") || (wantMD && resolvedMD == ""),
		WritesAnyFile:       resolvedJSON != "" || resolvedMD != "",
	}, nil
}

func collectProtectedInputs(decisionsDB, quotaLedger, swarmsDir string, swarmDBs []string) ([]string, error) {
	var protected []string
	seen := make(map[string]struct{})
	add := func(p string) {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			return
		}
		if _, ok := seen[trimmed]; !ok {
			seen[trimmed] = struct{}{}
			protected = append(protected, trimmed)
		}
	}
	addSQLite := func(p string) {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			return
		}
		bases := []string{trimmed}
		if canon := canonicalizePath(trimmed); canon != "" && canon != trimmed {
			bases = append(bases, canon)
		}
		for _, base := range bases {
			add(base)
			add(base + "-wal")
			add(base + "-shm")
			add(base + "-journal")
		}
	}
	addSQLite(decisionsDB)
	add(quotaLedger)
	if canonLedger := canonicalizePath(strings.TrimSpace(quotaLedger)); canonLedger != "" {
		add(canonLedger)
	}
	add(swarmsDir)
	for _, s := range swarmDBs {
		addSQLite(s)
	}
	if strings.TrimSpace(swarmsDir) != "" {
		discovered, err := discoverSwarmDBPaths(Config{SwarmsDir: swarmsDir})
		if err != nil {
			return nil, err
		}
		for _, s := range discovered {
			addSQLite(s)
		}
	}
	return protected, nil
}

func validatePlanAgainstInputs(plan OutputPlan, protectedInputs []string) error {
	targets := []struct {
		label string
		path  string
	}{
		{"json output", plan.JSONPath},
		{"markdown output", plan.MarkdownPath},
	}
	if plan.JSONPath != "" && plan.MarkdownPath != "" && sameTargetPath(plan.JSONPath, plan.MarkdownPath) {
		return fmt.Errorf("replay: json output %q and markdown output %q resolve to the same file", plan.JSONPath, plan.MarkdownPath)
	}
	for _, tgt := range targets {
		if tgt.path == "" {
			continue
		}
		if fi, err := os.Stat(tgt.path); err == nil && fi.IsDir() {
			return fmt.Errorf("replay: %s %q is an existing directory", tgt.label, tgt.path)
		}
		for _, in := range protectedInputs {
			if sameTargetPath(tgt.path, in) {
				return fmt.Errorf("replay: refusing to overwrite read-only input %q via %s %q", in, tgt.label, tgt.path)
			}
		}
	}
	return nil
}

// PreflightOutputs resolves and validates all output destinations against every
// configured and discovered input path (including symlink/hardlink aliases via
// os.SameFile) before running replay or writing any file.
func PreflightOutputs(cfg Config, format, outDir, jsonPath, mdPath string) (OutputPlan, error) {
	plan, err := resolveOutputPlan(format, outDir, jsonPath, mdPath)
	if err != nil {
		return OutputPlan{}, err
	}
	protected, err := collectProtectedInputs(cfg.DecisionsDBPath, cfg.QuotaLedgerPath, cfg.SwarmsDir, cfg.SwarmDBPaths)
	if err != nil {
		return OutputPlan{}, err
	}
	if err := validatePlanAgainstInputs(plan, protected); err != nil {
		return OutputPlan{}, err
	}
	return plan, nil
}

// ValidateOutputPaths resolves and validates all output destinations for r.Inputs
// before any directory creation or file write occurs.
func ValidateOutputPaths(inputs InputSummary, format, outDir, jsonPath, mdPath string) (OutputPlan, error) {
	plan, err := resolveOutputPlan(format, outDir, jsonPath, mdPath)
	if err != nil {
		return OutputPlan{}, err
	}
	protected, err := collectProtectedInputs(inputs.DecisionsDBPath, inputs.QuotaLedgerPath, inputs.SwarmsDir, inputs.SwarmDBPaths)
	if err != nil {
		return OutputPlan{}, err
	}
	if err := validatePlanAgainstInputs(plan, protected); err != nil {
		return OutputPlan{}, err
	}
	return plan, nil
}

// WriteOutputs validates all resolved output paths against all inputs (preventing
// accidental truncation/overwrite of read-only inputs) and writes JSON and/or
// Markdown replay outputs cleanly into writers or files.
func WriteOutputs(r Report, format string, outDir, jsonPath, mdPath string, stdout io.Writer) error {
	plan, err := ValidateOutputPaths(r.Inputs, format, outDir, jsonPath, mdPath)
	if err != nil {
		return err
	}
	if strings.TrimSpace(outDir) != "" && (plan.JSONPath != "" || plan.MarkdownPath != "") {
		if err := os.MkdirAll(filepath.Clean(strings.TrimSpace(outDir)), 0o755); err != nil {
			return fmt.Errorf("replay: create out dir: %w", err)
		}
	}

	if plan.WantJSON {
		raw, err := RenderJSON(r)
		if err != nil {
			return err
		}
		if plan.JSONPath != "" {
			if err := os.MkdirAll(filepath.Dir(plan.JSONPath), 0o755); err != nil {
				return fmt.Errorf("replay: mkdir for json out: %w", err)
			}
			if err := os.WriteFile(plan.JSONPath, raw, 0o644); err != nil {
				return fmt.Errorf("replay: write json: %w", err)
			}
		} else if stdout != nil {
			if _, err := stdout.Write(raw); err != nil {
				return err
			}
		}
	}
	if plan.WantMarkdown {
		md := RenderMarkdown(r)
		if plan.MarkdownPath != "" {
			if err := os.MkdirAll(filepath.Dir(plan.MarkdownPath), 0o755); err != nil {
				return fmt.Errorf("replay: mkdir for md out: %w", err)
			}
			if err := os.WriteFile(plan.MarkdownPath, []byte(md), 0o644); err != nil {
				return fmt.Errorf("replay: write markdown: %w", err)
			}
		} else if stdout != nil {
			if _, err := io.WriteString(stdout, md); err != nil {
				return err
			}
		}
	}
	return nil
}
