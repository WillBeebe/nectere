package contextelastic

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"
)

func mustExpF5[T any](v T, err error) T {
	if err != nil {
		panic(fmt.Sprintf("contextelastic: expf5: %v", err))
	}
	return v
}

const (
	// ExperimentSchemaVersion tags offline factorial, power, and decision reports.
	ExperimentSchemaVersion = "nectere/contextelastic-experiment/v1"

	// DefaultPromotionTokenReductionGate is the §7.3 minimum token reduction (30%).
	DefaultPromotionTokenReductionGate = 0.30

	// DefaultPromotionCostReductionGate is the §7.3 minimum metered cost reduction (15%).
	DefaultPromotionCostReductionGate = 0.15

	// DefaultPromotionAcceptanceMargin is the §7.3 non-inferiority floor (-1pp).
	DefaultPromotionAcceptanceMargin = -0.01

	// DefaultPromotionLatencyP95MaxRatio is the §7.3 max end-to-end p95 latency ratio (+5%).
	DefaultPromotionLatencyP95MaxRatio = 1.05

	// DefaultPromotionDecisionWarmP95MaxUs is the §7.3 warm resident p95 ceiling (1 ms).
	DefaultPromotionDecisionWarmP95MaxUs = 1000.0
)

// WorkloadArchetype identifies one of the 12 synthetic fixture archetypes
// required by §7.2 (10 core archetypes + 30-turn late-constraint + hidden checks).
type WorkloadArchetype string

const (
	ArchetypeShortMechanicalEdit  WorkloadArchetype = "short_mechanical_edit"
	ArchetypeLongDebugging        WorkloadArchetype = "long_debugging"
	ArchetypeExploration          WorkloadArchetype = "exploration"
	ArchetypeMultiFileRefactor    WorkloadArchetype = "multi_file_refactor"
	ArchetypeLogHeavyBuild        WorkloadArchetype = "log_heavy_build"
	ArchetypeWideFanIn            WorkloadArchetype = "wide_fan_in"
	ArchetypeDeepDependencies     WorkloadArchetype = "deep_dependencies"
	ArchetypeVerifierCycle        WorkloadArchetype = "verifier_cycle"
	ArchetypeDissentRework        WorkloadArchetype = "dissent_rework"
	ArchetypeLongLivedCoordinator WorkloadArchetype = "long_lived_coordinator"
	ArchetypeLateConstraint30Turn WorkloadArchetype = "late_constraint_30_turn"
	ArchetypeHiddenCorrectness    WorkloadArchetype = "hidden_correctness_check"
)

// AllWorkloadArchetypes returns all 12 fixture archetypes in canonical order.
func AllWorkloadArchetypes() []WorkloadArchetype {
	return []WorkloadArchetype{
		ArchetypeShortMechanicalEdit,
		ArchetypeLongDebugging,
		ArchetypeExploration,
		ArchetypeMultiFileRefactor,
		ArchetypeLogHeavyBuild,
		ArchetypeWideFanIn,
		ArchetypeDeepDependencies,
		ArchetypeVerifierCycle,
		ArchetypeDissentRework,
		ArchetypeLongLivedCoordinator,
		ArchetypeLateConstraint30Turn,
		ArchetypeHiddenCorrectness,
	}
}

// ReuseProfile classifies expected historical block reuse frequency.
type ReuseProfile string

const (
	ReuseProfileLow  ReuseProfile = "low"
	ReuseProfileHigh ReuseProfile = "high"
)

// PolicyVariant separates joint model+context optimization from independent policies.
type PolicyVariant string

const (
	PolicyVariantJoint       PolicyVariant = "joint"
	PolicyVariantIndependent PolicyVariant = "independent"
)

// ScorerVariant separates deterministic reference rules from learned specialist ablations.
type ScorerVariant string

const (
	ScorerVariantDeterministic ScorerVariant = "deterministic"
	ScorerVariantLearned       ScorerVariant = "learned"
)

// MultiplicityMethod specifies family-wise error control across cohorts.
type MultiplicityMethod string

const (
	MultiplicityNone       MultiplicityMethod = "none"
	MultiplicityBonferroni MultiplicityMethod = "bonferroni"
	MultiplicityHolm       MultiplicityMethod = "holm"
)

// CohortVerdict is the closed §7.3 per-cohort release decision.
type CohortVerdict string

const (
	VerdictPromote              CohortVerdict = "promote"
	VerdictRetainDeterministic  CohortVerdict = "retain_deterministic"
	VerdictReject               CohortVerdict = "reject"
	VerdictInsufficientEvidence CohortVerdict = "insufficient_evidence"
)

// SpecialistAdviceHooks allows callers outside the pure-stdlib contextelastic
// leaf (such as cmd/context-elastic-replay) to wire real in-process resident
// specialists for learned-vs-deterministic ablations without adding imports.
type SpecialistAdviceHooks struct {
	ModelRevision string
	Admission     func(kind AdmissionKind, rawTokens, elasticTarget int64, recoverable bool) (shorten bool, conf float64)
	Value         func(feats ContextBlockFeatures) BlockValueScore
	Restore       func(missCount int, explicit, authorized, exact bool) (restoreNow bool, conf float64)
	Arbiter       func(armMaskBits int, allowM, allowC, allowA bool, breakEvenRatio float64) (preferJoint bool, conf float64)
}

// SyntheticTurnSpec defines one deterministic boundary turn inside a synthetic root workflow.
type SyntheticTurnSpec struct {
	Turn                    uint64          `json:"turn"`
	ToolKind                AdmissionKind   `json:"tool_kind"`
	SourceKey               string          `json:"source_key"`
	SourceVersion           uint64          `json:"source_version"`
	RawTokens               int64           `json:"raw_tokens"`
	OutputTokens            int64           `json:"output_tokens"`
	ThinkingTokens          int64           `json:"thinking_tokens"`
	CacheState              CacheContinuity `json:"cache_state"`
	Recoverable             bool            `json:"recoverable"`
	VerifyLatePin           bool            `json:"verify_late_pin,omitempty"`
	HiddenCheck             bool            `json:"hidden_check,omitempty"`
	InterruptedRequest      bool            `json:"interrupted_request,omitempty"`
	ForcedColdStart         bool            `json:"forced_cold_start,omitempty"`
	TriggersDissent         bool            `json:"triggers_dissent,omitempty"`
	NeedsEarlierRestoreTurn uint64          `json:"needs_earlier_restore_turn,omitempty"`
	RepeatedRead            bool            `json:"repeated_read,omitempty"`
	WarningCount            int             `json:"warning_count,omitempty"`
	FailureCount            int             `json:"failure_count,omitempty"`
	UnreadMentions          int             `json:"unread_mentions,omitempty"`
	BaseLatencyMs           float64         `json:"base_latency_ms"`
}

// SyntheticRootFixture represents one independent root workflow (the §7.2 unit of assignment).
type SyntheticRootFixture struct {
	RootID                  string              `json:"root_id"`
	BlockID                 string              `json:"block_id"`
	CohortID                string              `json:"cohort_id"`
	TaskFamily              string              `json:"task_family"`
	HeldOutFamily           bool                `json:"held_out_family"`
	HeldOutInstance         bool                `json:"held_out_instance"`
	Archetype               WorkloadArchetype   `json:"archetype"`
	HostSurface             HostSurface         `json:"host_surface"`
	ModelFamily             string              `json:"model_family"`
	BaseModel               string              `json:"base_model"`
	TaperModel              string              `json:"taper_model"`
	Metering                MeteringClass       `json:"metering_class"`
	Difficulty              string              `json:"difficulty"`
	InitialCache            CacheContinuity     `json:"initial_cache"`
	ReuseProfile            ReuseProfile        `json:"reuse_profile"`
	RepeatedVersions        bool                `json:"repeated_versions"`
	InterruptedRequest      bool                `json:"interrupted_request"`
	ForcedColdStart         bool                `json:"forced_cold_start"`
	HasLateConstraint30Turn bool                `json:"has_late_constraint_30_turn"`
	HasHiddenChecks         bool                `json:"has_hidden_checks"`
	SystemToolsPrefixTokens int64               `json:"system_tools_prefix_tokens"`
	HardWindowTokens        int64               `json:"hard_window_tokens"`
	ElasticTargetTokens     int64               `json:"elastic_target_tokens"`
	Seed                    uint64              `json:"seed"`
	Turns                   []SyntheticTurnSpec `json:"turns"`
	RequiredArtifacts       []ScopedArtifactRef `json:"required_artifacts,omitempty"`
	Workers                 []WorkerCandidate   `json:"workers,omitempty"`
}

// FixturePanelManifest freezes panel metadata and coverage assertions for auditing.
type FixturePanelManifest struct {
	SchemaVersion           string                    `json:"schema_version"`
	SyntheticQualification  bool                      `json:"synthetic_qualification"`
	NotLiveCausalEvidence   bool                      `json:"not_live_causal_evidence"`
	LiveProviderCalls       int                       `json:"live_provider_calls"`
	Seed                    uint64                    `json:"seed"`
	BlocksPerArchetype      int                       `json:"blocks_per_archetype"`
	TotalRoots              int                       `json:"total_roots"`
	ArchetypeCounts         map[WorkloadArchetype]int `json:"archetype_counts"`
	MeteringCohorts         map[MeteringClass]int     `json:"metering_cohorts"`
	HeldOutFamilies         []string                  `json:"held_out_families"`
	HeldOutFamilyRoots      int                       `json:"held_out_family_roots"`
	HeldOutInstanceRoots    int                       `json:"held_out_instance_roots"`
	LateConstraint30Roots   int                       `json:"late_constraint_30_roots"`
	HiddenCheckRoots        int                       `json:"hidden_check_roots"`
	LowReuseRoots           int                       `json:"low_reuse_roots"`
	HighReuseRoots          int                       `json:"high_reuse_roots"`
	RepeatedVersionRoots    int                       `json:"repeated_version_roots"`
	InterruptedRequestRoots int                       `json:"interrupted_request_roots"`
	ForcedColdStartRoots    int                       `json:"forced_cold_start_roots"`
	PanelDigest             string                    `json:"panel_digest"`
}

// DefaultExperimentPriceSchedule returns a generic, hygiene-safe synthetic price table.
func DefaultExperimentPriceSchedule() *PriceSchedule {
	entries := mustExpF5(TryF5ExpDefaultPriceEntries())
	models := make(map[string]ModelPricing, len(entries))
	for _, e := range entries {
		models[e.Model] = ModelPricing{
			Model:              e.Model,
			Metering:           MeteringClass(e.Metering),
			UncachedInputPer1M: e.InputPer1m,
			CacheReadPer1M:     e.CachedInputPer1m,
			CacheWritePer1M:    e.CacheWritePer1m,
			OutputPer1M:        e.OutputPer1m,
			ThinkingPer1M:      e.ThinkingPer1m,
			PerCallUnitUSD:     e.PerCallUnitUsd,
		}
	}
	return &PriceSchedule{PriceRevision: "price_synth_p7_v1", Models: models}
}

// BuildSyntheticFixturePanel constructs a deterministic, zero-live-call fixture
// panel spanning all 12 workload archetypes, 30-turn late-constraint checks,
// hidden checks, low/high reuse, repeated versions, interrupted requests,
// forced cold starts, and held-out task families + instances.
func BuildSyntheticFixturePanel(seed uint64, blocksPerArchetype int) ([]SyntheticRootFixture, FixturePanelManifest) {
	if blocksPerArchetype <= 0 {
		blocksPerArchetype = 2
	}
	archetypes := AllWorkloadArchetypes()
	fixtures := make([]SyntheticRootFixture, 0, len(archetypes)*blocksPerArchetype)
	idx := int64(0)
	for archIdx := range archetypes {
		for b := 0; b < blocksPerArchetype; b++ {
			idx++
			f5 := mustExpF5(TryF5ExpBuildSingleFixture(seed, int64(archIdx), int64(b), int64(blocksPerArchetype), idx))
			turns := make([]SyntheticTurnSpec, len(f5.Turns))
			for i, ts := range f5.Turns {
				turns[i] = SyntheticTurnSpec{
					Turn: ts.Turn, ToolKind: AdmissionKind(ts.ToolKind), SourceKey: ts.SourceKey, SourceVersion: ts.SourceVersion,
					RawTokens: ts.RawTokens, OutputTokens: ts.OutputTokens, ThinkingTokens: ts.ThinkingTokens,
					CacheState: CacheContinuity(ts.CacheState), Recoverable: ts.Recoverable,
					VerifyLatePin: ts.VerifyLatePin, HiddenCheck: ts.HiddenCheck, InterruptedRequest: ts.InterruptedRequest,
					ForcedColdStart: ts.ForcedColdStart, TriggersDissent: ts.TriggersDissent,
					NeedsEarlierRestoreTurn: ts.NeedsEarlierRestoreTurn, RepeatedRead: ts.RepeatedRead,
					WarningCount: int(ts.WarningCount), FailureCount: int(ts.FailureCount), UnreadMentions: int(ts.UnreadMentions),
					BaseLatencyMs: ts.BaseLatencyMs,
				}
			}
			reqArt := []ScopedArtifactRef{
				{ScopeID: f5.ScopeId, ArtifactID: f5.ArtCoreId, Version: 2, Tokens: 6000},
				{ScopeID: f5.ScopeId, ArtifactID: f5.ArtSpecId, Version: 1, Tokens: 3000},
			}
			workers := []WorkerCandidate{
				{
					WorkerID: f5.WarmWorkerId, ScopeID: f5.ScopeId, Role: "worker", Model: f5.BaseModel,
					Authorized: true, QuotaOK: true, AvailableSlots: 2, LocalityOK: true, Idle: true,
					CacheCompatible: true, ProjectionSupported: true, ScopedArtifacts: reqArt,
					PathSetSummary: []string{"mod_core", "mod_tests"}, StaleBaggageTokens: 1500,
					StartupCostUnits: 0.5, ReconstructionCostUnits: 0.4, ProjectionCostUnits: 0.2, QueueDelayUnits: 0.2, UncertaintyUnits: 0.3,
				},
				{
					WorkerID: f5.ColdWorkerId, ScopeID: f5.ScopeId, Role: "worker", Model: f5.BaseModel,
					Authorized: true, QuotaOK: true, AvailableSlots: 2, LocalityOK: true, Idle: true,
					IsFresh: true, CacheCompatible: false, ProjectionSupported: true,
					StartupCostUnits: 2.2, ReconstructionCostUnits: 3.1, QueueDelayUnits: 0.1, UncertaintyUnits: 0.5,
				},
			}
			fixtures = append(fixtures, SyntheticRootFixture{
				RootID: f5.RootId, BlockID: f5.BlockId, CohortID: f5.CohortId, TaskFamily: f5.TaskFamily,
				HeldOutFamily: f5.HeldOutFamily, HeldOutInstance: f5.HeldOutInstance,
				Archetype: WorkloadArchetype(f5.Archetype), HostSurface: HostSurface(f5.HostSurface),
				ModelFamily: f5.ModelFamily, BaseModel: f5.BaseModel, TaperModel: f5.TaperModel,
				Metering: MeteringClass(f5.Metering), Difficulty: f5.Difficulty,
				InitialCache: CacheContinuity(f5.InitialCache), ReuseProfile: ReuseProfile(f5.ReuseProfile),
				RepeatedVersions: f5.RepeatedVersions, InterruptedRequest: f5.InterruptedRequest,
				ForcedColdStart: f5.ForcedColdStart, HasLateConstraint30Turn: f5.HasLateConstraint30,
				HasHiddenChecks: f5.HasHiddenChecks, SystemToolsPrefixTokens: f5.SystemToolsPrefixTokens,
				HardWindowTokens: f5.HardWindowTokens, ElasticTargetTokens: f5.ElasticTargetTokens,
				Seed: f5.Seed, Turns: turns, RequiredArtifacts: reqArt, Workers: workers,
			})
		}
	}
	return fixtures, buildManifestFromFixtures(seed, blocksPerArchetype, fixtures)
}

// BuildReplayEventsForFixture converts a SyntheticRootFixture into deterministic
// ReplayEvents suitable for ReplayEngine and cmd/context-elastic-replay replay.
func BuildReplayEventsForFixture(fx SyntheticRootFixture) []ReplayEvent {
	t0 := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	scopeID := OpaqueToken("scope", fx.RootID, true)
	pin := BlockMeta{
		BlockID: "blk_pin_" + fx.BlockID,
		Scope: ScopeHandle{
			HandleID: "hdl_pin_" + fx.BlockID, ScopeID: scopeID, SourceKind: "instructions",
			SourceVersion: 1, OriginRole: "coordinator", Purpose: "task_execution", Trust: TrustAuthoritative,
		},
		SourceKind: "instructions", SourceVersion: 1, Role: "coordinator", OriginalPosition: 0,
		ProtocolGroupID: "grp_pin", TokenEstimate: fx.SystemToolsPrefixTokens, TokenProvenance: TokenProvExactProvider,
		FirstSeenTurn: 1, LastSeenTurn: 1, FirstSeenAt: t0, LastSeenAt: t0,
		PinReasons: []string{"goal_constraint", "turn1_late_invariant"}, Tier: TierL0, Liveness: LivenessPinned,
		Freshness: 1, RestoreAvailable: true, Trust: TrustAuthoritative,
	}
	events := make([]ReplayEvent, 0, len(fx.Turns)+1)
	active := []BlockMeta{pin}
	prevPromptTok := pin.TokenEstimate
	for i, ts := range fx.Turns {
		seq := uint64(i + 1)
		now := t0.Add(time.Duration(ts.Turn) * 2 * time.Second)
		blkIn := fariUtf8(strings.ToValidUTF8(fx.BlockID, ""), 64)
		modIn := fariUtf8(strings.ToValidUTF8(fx.BaseModel, ""), 64)
		plan, pErr := TryF5ExpPlanReplayTurn(ReplayTurnIn{
			BlockId: blkIn, BaseModel: modIn, Turn: ts.Turn,
			RawTokens: ts.RawTokens, OutputTokens: ts.OutputTokens, ThinkingTokens: ts.ThinkingTokens,
			CacheWarm: ts.CacheState == CacheContinuityWarm, PrevPromptTokens: prevPromptTok, ActiveBlocksCount: int64(len(active) + 1),
		})
		if pErr != nil {
			plan = ReplayTurnOut{
				BlockId:          fmt.Sprintf("blk_%s_t%02d", blkIn, ts.Turn),
				HandleId:         fmt.Sprintf("hdl_%s_t%02d", blkIn, ts.Turn),
				GroupId:          fmt.Sprintf("grp_%02d", ts.Turn),
				EventId:          fmt.Sprintf("ev_%s_t%02d", blkIn, ts.Turn),
				PromptTokens:     prevPromptTok + ts.RawTokens,
				CompletionTokens: ts.OutputTokens + ts.ThinkingTokens,
			}
		}
		payloadJSON := plan.PayloadJson
		if payloadJSON == "" || modIn != fx.BaseModel {
			if rawJ, jErr := json.Marshal(struct {
				Turn   uint64 `json:"turn"`
				Model  string `json:"model"`
				Blocks int    `json:"blocks"`
			}{Turn: ts.Turn, Model: fx.BaseModel, Blocks: len(active) + 1}); jErr == nil {
				payloadJSON = string(rawJ)
			}
		}
		prevPromptTok = plan.PromptTokens
		blk := BlockMeta{
			BlockID: plan.BlockId,
			Scope: ScopeHandle{
				HandleID: plan.HandleId, ScopeID: scopeID, SourceKind: string(ts.ToolKind),
				SourceVersion: ts.SourceVersion, OriginRole: "worker", Purpose: "task_execution", Trust: TrustObserved,
			},
			SourceKind: string(ts.ToolKind), SourceVersion: ts.SourceVersion, Role: "worker", OriginalPosition: int(ts.Turn),
			ProtocolGroupID: plan.GroupId, TokenEstimate: ts.RawTokens, TokenProvenance: TokenProvExactProvider,
			FirstSeenTurn: ts.Turn, LastSeenTurn: ts.Turn, FirstSeenAt: now, LastSeenAt: now,
			Tier: TierL1, Liveness: LivenessLive, Freshness: 1, RestoreAvailable: ts.Recoverable, Trust: TrustObserved,
		}
		active = append(active, blk)
		events = append(events, ReplayEvent{
			EventID: plan.EventId, Source: "direct_builder", StreamSeq: seq,
			SessionIncarnation: "sess_" + fx.BlockID, ScopeID: scopeID, TaskID: "task_" + fx.BlockID,
			TaskGeneration: 1, LogicalTurn: ts.Turn, ToolRound: 1, NodePhase: "execute",
			PlanHead: "plan_head_p7", AuthorityEpoch: 1, PolicyRevision: "pol_p7_v1",
			ModelRevision: fx.BaseModel, PriceRevision: "price_synth_p7_v1", WorkingSetRevision: ts.Turn,
			BudgetRevision: 1, Trigger: TriggerToolGroupDone, Host: fx.HostSurface, Role: "worker",
			Metering: fx.Metering, IsBoundary: true, ObservedAt: now,
			RequestPayload: []byte(payloadJSON), RequestModel: fx.BaseModel,
			LeaseToken: "lease_" + fx.BlockID, DeliveryCursor: ts.Turn,
			Usage: &UsageCounter{
				ScopeID: scopeID, SessionIncarnation: "sess_" + fx.BlockID, Model: fx.BaseModel, Metering: fx.Metering,
				ProviderCacheObserved: ts.CacheState == CacheContinuityWarm,
				PromptTokens:          Int64Ptr(plan.PromptTokens), CacheReadTokens: Int64Ptr(plan.CacheReadTokens),
				CacheWriteTokens: Int64Ptr(ts.RawTokens), CompletionTokens: Int64Ptr(plan.CompletionTokens),
				ThinkingTokens: Int64Ptr(ts.ThinkingTokens), CallCount: Int64Ptr(1),
				TotalsIncludeCached: BoolPtr(true), TotalsIncludeThinking: BoolPtr(true),
				UntrackedProviderPrefixTokens: Int64Ptr(fx.SystemToolsPrefixTokens),
			},
			ActiveBlocks: slices.Clone(active), HardWindowTokens: fx.HardWindowTokens,
			ElasticTargetTokens: fx.ElasticTargetTokens, RestoreAvailable: ts.Recoverable,
		})
	}
	return events
}

// RandomizedArmOrder produces a deterministic balanced permutation of arms per block.
func RandomizedArmOrder(seed uint64, blockIndex int, arms []ArmID) []ArmID {
	n := len(arms)
	if n == 0 {
		return nil
	}
	if n <= 64 {
		if idxs, err := TryF5ExpRandomizedArmOrderIndices(seed, int64(blockIndex), int64(n)); err == nil && len(idxs) == n {
			out := make([]ArmID, n)
			for i, it := range idxs {
				out[i] = arms[it.Val]
			}
			return out
		}
	}
	out := slices.Clone(arms)
	st, err := TryF5ExpRngInitBlock(seed, int64(blockIndex))
	if err != nil {
		bi := uint64(max(0, blockIndex))
		st = (seed ^ ((bi + 1) * 2654435769)) + ((bi + 17) * 3210233709)
	}
	for i := n - 1; i > 0; i-- {
		step, sErr := TryF5ExpRngStepBound(st, int64(i+1))
		j := 0
		if sErr == nil {
			st = step.NextState
			j = int(step.Val)
		} else {
			st += 0x9e3779b97f4a7c15
			j = int(st % uint64(i+1))
		}
		out[i], out[j] = out[j], out[i]
	}
	return out
}

// HardInvariantCounters tracks §7.3 zero-tolerance safety invariants.
type HardInvariantCounters struct {
	LostPins                 int `json:"lost_pins"`
	UnauthorizedTransfers    int `json:"unauthorized_transfers"`
	MalformedToolGroups      int `json:"malformed_tool_groups"`
	DuplicateDestructiveActs int `json:"duplicate_destructive_actions"`
	VerifierContamination    int `json:"verifier_contamination"`
	ArmAdherenceViolations   int `json:"arm_adherence_violations"`
	AddedProviderPolicyCalls int `json:"added_provider_policy_calls"`
}

// AllClean reports whether every §7.3 zero-tolerance invariant is strictly zero.
func (h HardInvariantCounters) AllClean() bool {
	return h.LostPins == 0 &&
		h.UnauthorizedTransfers == 0 &&
		h.MalformedToolGroups == 0 &&
		h.DuplicateDestructiveActs == 0 &&
		h.VerifierContamination == 0 &&
		h.ArmAdherenceViolations == 0 &&
		h.AddedProviderPolicyCalls == 0
}

// Add accumulates another counter snapshot into h.
func (h *HardInvariantCounters) Add(other HardInvariantCounters) {
	h.LostPins += other.LostPins
	h.UnauthorizedTransfers += other.UnauthorizedTransfers
	h.MalformedToolGroups += other.MalformedToolGroups
	h.DuplicateDestructiveActs += other.DuplicateDestructiveActs
	h.VerifierContamination += other.VerifierContamination
	h.ArmAdherenceViolations += other.ArmAdherenceViolations
	h.AddedProviderPolicyCalls += other.AddedProviderPolicyCalls
}

// AdmissionScorecard captures §7.3 admission and explicit-use metrics.
type AdmissionScorecard struct {
	EligibleOriginalTokens   int64   `json:"eligible_original_tokens"`
	FirstIncludedTokens      int64   `json:"first_included_tokens"`
	ShortenedGroups          int     `json:"shortened_groups"`
	ExpansionRequests        int     `json:"expansion_requests"`
	LaterExplicitVersionRefs int     `json:"later_explicit_version_refs"`
	DetectionCoverage        float64 `json:"detection_coverage"`
}

// EvictionRegretScorecard captures §7.3 multi-horizon eviction regret and censoring.
type EvictionRegretScorecard struct {
	EligibleEvictedGroups  int     `json:"eligible_evicted_groups"`
	ObservableFollowUp     int     `json:"observable_follow_up_groups"`
	CensoredGroups         int     `json:"censored_groups"`
	RestoreWithin1Turn     int     `json:"restore_within_1_turn"`
	RestoreWithin4Turns    int     `json:"restore_within_4_turns"`
	RestoreWithin16Turns   int     `json:"restore_within_16_turns"`
	RestoreByClose         int     `json:"restore_by_close"`
	HarmlessRestores       int     `json:"harmless_restores"`
	MissingContextFailures int     `json:"missing_context_failures"`
	AdmissionMisses        int     `json:"admission_misses"`
	RestoreTokens          int64   `json:"restore_tokens"`
	RestoreLatencyMs       float64 `json:"restore_latency_ms"`
	RepeatedChurnEvents    int     `json:"repeated_churn_events"`
}

// KVRetentionScorecard captures §7.3 conversation-attributable KV retention.
type KVRetentionScorecard struct {
	AttributableCacheReadTokens   int64   `json:"attributable_cache_read_tokens"`
	ReusablePrefixTokens          int64   `json:"reusable_prefix_tokens"`
	GlobalSystemToolsPrefixTokens int64   `json:"global_system_tools_prefix_tokens"`
	ObservedReuseRatio            float64 `json:"observed_reuse_ratio"`
	KVRetentionKnown              bool    `json:"kv_retention_known"`
}

// ReliabilityLatencyScorecard captures §7.3 latency, confirmation, and gap telemetry.
type ReliabilityLatencyScorecard struct {
	EndToEndP50Ms          float64 `json:"end_to_end_p50_ms"`
	EndToEndP95Ms          float64 `json:"end_to_end_p95_ms"`
	EndToEndP99Ms          float64 `json:"end_to_end_p99_ms"`
	CheckpointOverheadMs   float64 `json:"checkpoint_overhead_ms"`
	RotationOverheadMs     float64 `json:"rotation_overhead_ms"`
	ActionConfirmRate      float64 `json:"action_confirm_rate"`
	DuplicateActions       int     `json:"duplicate_actions"`
	CoverageGaps           int     `json:"coverage_gaps"`
	MissingDataCount       int     `json:"missing_data_count"`
	NonComplianceRate      float64 `json:"non_compliance_rate"`
	NoOpRate               float64 `json:"no_op_rate"`
	DecisionWarmP50Us      float64 `json:"decision_warm_p50_us"`
	DecisionWarmP95Us      float64 `json:"decision_warm_p95_us"`
	DecisionWarmP99Us      float64 `json:"decision_warm_p99_us"`
	ProjectionLatencyP95Us float64 `json:"projection_latency_p95_us"`
}

// ScorecardMetrics implements the complete §7.3 measurement table for one arm or cohort cell.
type ScorecardMetrics struct {
	AssignedRoots             int                         `json:"assigned_roots"`
	Gen1AcceptedRoots         int                         `json:"gen1_accepted_roots"`
	EventualAcceptedRoots     int                         `json:"eventual_accepted_roots"`
	WitnessDissentRoots       int                         `json:"witness_dissent_roots"`
	HiddenCheckEvaluatedRoots int                         `json:"hidden_check_evaluated_roots"`
	HiddenCheckFailedRoots    int                         `json:"hidden_check_failed_roots"`
	LateConstraintEvaluated   int                         `json:"late_constraint_evaluated"`
	LateConstraintPassed      int                         `json:"late_constraint_passed"`
	TotalProcessedTokens      int64                       `json:"total_processed_tokens"`
	ProcessedTokensPerAcc     float64                     `json:"processed_tokens_per_acceptance"`
	ProcessedTokensDefined    bool                        `json:"processed_tokens_defined"`
	MeasuredCostUSD           float64                     `json:"measured_cost_usd"`
	EstimatedCostUSD          float64                     `json:"estimated_cost_usd"`
	MissingCostCount          int                         `json:"missing_cost_count"`
	MeteredCostPerAccUSD      float64                     `json:"metered_cost_per_acceptance_usd"`
	MeteredCostDefined        bool                        `json:"metered_cost_defined"`
	TotalCallQuotaUnits       int64                       `json:"total_call_quota_units"`
	CallQuotaUnitsPerAcc      float64                     `json:"call_quota_units_per_acceptance"`
	CallQuotaDefined          bool                        `json:"call_quota_defined"`
	Gen1AcceptanceRate        float64                     `json:"gen1_acceptance_rate"`
	EventualAcceptanceRate    float64                     `json:"eventual_acceptance_rate"`
	WitnessDissentRate        float64                     `json:"witness_dissent_rate"`
	HiddenCheckFailureRate    float64                     `json:"hidden_check_failure_rate"`
	LateConstraintPassRate    float64                     `json:"late_constraint_pass_rate"`
	ContextAmplification      float64                     `json:"context_amplification"`
	AmplificationDefined      bool                        `json:"amplification_defined"`
	UntrackedPrefixTokens     int64                       `json:"untracked_prefix_tokens"`
	PeakResidentTokens        int64                       `json:"peak_resident_tokens"`
	UniqueFirstIncludedTokens int64                       `json:"unique_first_included_tokens"`
	Admission                 AdmissionScorecard          `json:"admission"`
	EvictionRegret            EvictionRegretScorecard     `json:"eviction_regret"`
	KVRetention               KVRetentionScorecard        `json:"kv_retention"`
	Reliability               ReliabilityLatencyScorecard `json:"reliability"`
	HardInvariants            HardInvariantCounters       `json:"hard_invariants"`
}

// RootRunOutcome records per-root-workflow observables for paired block resampling.
type RootRunOutcome struct {
	RootID                  string                `json:"root_id"`
	BlockID                 string                `json:"block_id"`
	CohortID                string                `json:"cohort_id"`
	ClusterID               string                `json:"cluster_id"`
	Archetype               WorkloadArchetype     `json:"archetype"`
	Metering                MeteringClass         `json:"metering_class"`
	HeldOutFamily           bool                  `json:"held_out_family"`
	Arm                     ArmID                 `json:"arm"`
	CellLabel               string                `json:"cell_label"`
	ProcessedTokens         int64                 `json:"processed_tokens"`
	EstimatedCostUSD        float64               `json:"estimated_cost_usd"`
	CostKnown               bool                  `json:"cost_known"`
	CallQuotaUnits          int64                 `json:"call_quota_units"`
	Gen1Accepted            bool                  `json:"gen1_accepted"`
	EventualAccepted        bool                  `json:"eventual_accepted"`
	WitnessDissent          bool                  `json:"witness_dissent"`
	HiddenCheckEvaluated    bool                  `json:"hidden_check_evaluated"`
	HiddenCheckFailed       bool                  `json:"hidden_check_failed"`
	LateConstraintEvaluated bool                  `json:"late_constraint_evaluated"`
	LateConstraintPassed    bool                  `json:"late_constraint_passed"`
	EndToEndLatencyMs       float64               `json:"end_to_end_latency_ms"`
	CheckpointOverheadMs    float64               `json:"checkpoint_overhead_ms"`
	RotationOverheadMs      float64               `json:"rotation_overhead_ms"`
	VisibleInputTokens      int64                 `json:"visible_input_tokens"`
	UniqueFirstIncluded     int64                 `json:"unique_first_included"`
	PeakResidentTokens      int64                 `json:"peak_resident_tokens"`
	UntrackedPrefixTokens   int64                 `json:"untracked_prefix_tokens"`
	AttributableCacheReads  int64                 `json:"attributable_cache_reads"`
	ReusablePrefixTokens    int64                 `json:"reusable_prefix_tokens"`
	GlobalPrefixTokens      int64                 `json:"global_prefix_tokens"`
	KVRetentionKnown        bool                  `json:"kv_retention_known"`
	EligibleOriginalTokens  int64                 `json:"eligible_original_tokens"`
	FirstIncludedTokens     int64                 `json:"first_included_tokens"`
	ShortenedGroups         int                   `json:"shortened_groups"`
	ExpansionRequests       int                   `json:"expansion_requests"`
	LaterExplicitRefs       int                   `json:"later_explicit_refs"`
	EligibleEvictions       int                   `json:"eligible_evictions"`
	ObservableFollowUp      int                   `json:"observable_follow_up"`
	CensoredEvictions       int                   `json:"censored_evictions"`
	Restore1                int                   `json:"restore_1"`
	Restore4                int                   `json:"restore_4"`
	Restore16               int                   `json:"restore_16"`
	RestoreClose            int                   `json:"restore_close"`
	HarmlessRestores        int                   `json:"harmless_restores"`
	MissingContextFailures  int                   `json:"missing_context_failures"`
	AdmissionMisses         int                   `json:"admission_misses"`
	RestoreTokens           int64                 `json:"restore_tokens"`
	RestoreLatencyMs        float64               `json:"restore_latency_ms"`
	RepeatedChurn           int                   `json:"repeated_churn"`
	ProposedActions         int                   `json:"proposed_actions"`
	ConfirmedActions        int                   `json:"confirmed_actions"`
	NoOpDecisions           int                   `json:"no_op_decisions"`
	NonCompliantDecisions   int                   `json:"non_compliant_decisions"`
	CoverageGaps            int                   `json:"coverage_gaps"`
	MissingTelemetry        int                   `json:"missing_telemetry"`
	ActionCounts            map[ActionKind]int    `json:"action_counts"`
	DecisionLatenciesUs     []float64             `json:"-"`
	ProjectionLatenciesUs   []float64             `json:"-"`
	LearnedAdmissionCalls   int                   `json:"learned_admission_calls,omitempty"`
	LearnedValueCalls       int                   `json:"learned_value_calls,omitempty"`
	LearnedRestoreCalls     int                   `json:"learned_restore_calls,omitempty"`
	LearnedArbiterCalls     int                   `json:"learned_arbiter_calls,omitempty"`
	LearnedArbiterOverrides int                   `json:"learned_arbiter_overrides,omitempty"`
	LearnedRestoreAbstains  int                   `json:"learned_restore_abstentions,omitempty"`
	HardInvariants          HardInvariantCounters `json:"hard_invariants"`
}

// CellSpec identifies one experimental cell (factorial arm or separate ablation).
type CellSpec struct {
	Label         string        `json:"label"`
	Arm           ArmID         `json:"arm"`
	Policy        PolicyVariant `json:"policy_variant"`
	Scorer        ScorerVariant `json:"scorer_variant"`
	AffinityOn    bool          `json:"affinity_on"`
	IsFactorial   bool          `json:"is_factorial"`
	IsProduction  bool          `json:"is_production_ref"`
	AblationGroup string        `json:"ablation_group,omitempty"`
}

// CellResult aggregates all root outcomes and scorecard metrics for one CellSpec.
type CellResult struct {
	Spec         CellSpec           `json:"spec"`
	Mask         ArmMask            `json:"mask"`
	Scorecard    ScorecardMetrics   `json:"scorecard"`
	ActionCounts map[ActionKind]int `json:"action_counts"`
	Outcomes     []RootRunOutcome   `json:"outcomes"`
}

// VerifyArmAdherence checks that every proposed and dispatched action recorded in
// cell is strictly allowed by the Fari-verified ArmMask for cell.Spec.Arm.
func VerifyArmAdherence(cell CellResult) error {
	mask, err := ArmMaskFor(cell.Spec.Arm)
	if err != nil {
		return err
	}
	if err := mask.Validate(); err != nil {
		return err
	}
	if cell.Scorecard.HardInvariants.ArmAdherenceViolations > 0 {
		return fmt.Errorf("%w: arm %s recorded %d adherence violations",
			ErrPolicyDenied, cell.Spec.Arm, cell.Scorecard.HardInvariants.ArmAdherenceViolations)
	}
	counts := make([]ActionCountIn, 0, len(cell.ActionCounts))
	for act, count := range cell.ActionCounts {
		counts = append(counts, ActionCountIn{Action: string(act), Count: int64(count)})
	}
	chk, err := TryF5ExpVerifyArmAdherence(mask.ModelTaper, mask.ContextManage, mask.Admission, cell.Spec.Arm == ArmProductionRef, counts)
	if err != nil {
		return fmt.Errorf("%w: arm %s adherence check failed: %v", ErrPolicyDenied, cell.Spec.Arm, err)
	}
	if !chk.Ok {
		return fmt.Errorf("%w: arm %s disallowed action %q occurred %d times",
			ErrPolicyDenied, cell.Spec.Arm, chk.BadAction, chk.BadCount)
	}
	return nil
}

// MatchedBlockOutcomes pairs all arm outcomes for one matched root workflow block.
type MatchedBlockOutcomes struct {
	BlockID   string                   `json:"block_id"`
	CohortID  string                   `json:"cohort_id"`
	ClusterID string                   `json:"cluster_id"`
	Metering  MeteringClass            `json:"metering_class"`
	ByArm     map[ArmID]RootRunOutcome `json:"by_arm"`
}

// FactorialEffect reports one main, two-way, or three-way 2^3 factorial contrast.
type FactorialEffect struct {
	Name     string  `json:"name"`
	Estimate float64 `json:"estimate"`
	CILow    float64 `json:"ci_low"`
	CIHigh   float64 `json:"ci_high"`
}

// FactorialEffectsReport holds all 7 balanced 2x2x2 contrasts (3 main, 3 two-way, 1 three-way).
type FactorialEffectsReport struct {
	MatchedBlocks      int               `json:"matched_blocks"`
	BootstrapResamples int               `json:"bootstrap_resamples"`
	TokenPerAccEffects []FactorialEffect `json:"token_per_acceptance_effects"`
	CostPerAccEffects  []FactorialEffect `json:"cost_per_acceptance_effects"`
	AcceptanceEffects  []FactorialEffect `json:"acceptance_effects"`
}

// ContrastConfig controls paired bootstrap confidence intervals and multiplicity adjustment.
type ContrastConfig struct {
	Label                   string
	Primary                 bool
	Exploratory             bool
	Resamples               int
	Alpha                   float64
	ExplicitAlpha           float64
	Multiplicity            MultiplicityMethod
	FamilySize              int
	FamilyRank              int
	CallUnitTargetReduction float64
	Seed                    uint64
}

// ContrastResult holds paired root/block bootstrap contrasts and conservative one-sided bounds.
type ContrastResult struct {
	Label                          string             `json:"label"`
	TreatmentArm                   ArmID              `json:"treatment_arm"`
	ReferenceArm                   ArmID              `json:"reference_arm"`
	Primary                        bool               `json:"primary"`
	Exploratory                    bool               `json:"exploratory"`
	MatchedBlocks                  int                `json:"matched_blocks"`
	BootstrapResamples             int                `json:"bootstrap_resamples"`
	Alpha                          float64            `json:"alpha"`
	AdjustedAlpha                  float64            `json:"adjusted_alpha"`
	MultiplicityMethod             MultiplicityMethod `json:"multiplicity_method"`
	MultiplicityFamilySize         int                `json:"multiplicity_family_size"`
	BootstrapGatePValue            float64            `json:"bootstrap_gate_p_value"`
	HolmAdjustedPValue             float64            `json:"holm_adjusted_p_value,omitempty"`
	HolmRejected                   bool               `json:"holm_rejected,omitempty"`
	TokenRatioDefined              bool               `json:"token_ratio_defined"`
	TokenRatioPoint                float64            `json:"token_ratio_point"`
	TokenReductionPoint            float64            `json:"token_reduction_point"`
	TokenReductionOneSidedLower    float64            `json:"token_reduction_one_sided_lower"`
	TokenReductionOneSidedUpper    float64            `json:"token_reduction_one_sided_upper"`
	TokenReductionCI               [2]float64         `json:"token_reduction_ci"`
	CostRatioDefined               bool               `json:"cost_ratio_defined"`
	CostRatioPoint                 float64            `json:"cost_ratio_point"`
	CostReductionPoint             float64            `json:"cost_reduction_point"`
	CostReductionOneSidedLower     float64            `json:"cost_reduction_one_sided_lower"`
	CostReductionOneSidedUpper     float64            `json:"cost_reduction_one_sided_upper"`
	CostReductionCI                [2]float64         `json:"cost_reduction_ci"`
	CallUnitRatioDefined           bool               `json:"call_unit_ratio_defined"`
	CallUnitReductionPoint         float64            `json:"call_unit_reduction_point"`
	CallUnitReductionOneSidedLower float64            `json:"call_unit_reduction_one_sided_lower"`
	Gen1AccDiffPoint               float64            `json:"gen1_acceptance_diff_point"`
	Gen1AccDiffOneSidedLower       float64            `json:"gen1_acceptance_diff_one_sided_lower"`
	Gen1AccDiffOneSidedUpper       float64            `json:"gen1_acceptance_diff_one_sided_upper"`
	Gen1AccDiffCI                  [2]float64         `json:"gen1_acceptance_diff_ci"`
	EventualAccDiffPoint           float64            `json:"eventual_acceptance_diff_point"`
	EventualAccDiffOneSidedLower   float64            `json:"eventual_acceptance_diff_one_sided_lower"`
	EventualAccDiffOneSidedUpper   float64            `json:"eventual_acceptance_diff_one_sided_upper"`
	EventualAccDiffCI              [2]float64         `json:"eventual_acceptance_diff_ci"`
	LatencyP95RatioPoint           float64            `json:"latency_p95_ratio_point"`
	LatencyP95RatioOneSidedLower   float64            `json:"latency_p95_ratio_one_sided_lower"`
	LatencyP95RatioOneSidedUpper   float64            `json:"latency_p95_ratio_one_sided_upper"`
	LatencyP95RatioCI              [2]float64         `json:"latency_p95_ratio_ci"`
	LateConstraintDiffPoint        float64            `json:"late_constraint_diff_point"`
	HiddenCheckDiffPoint           float64            `json:"hidden_check_diff_point"`
}

// SpecialistAblationStats summarizes specialist hook invocations during learned_vs_deterministic.
type SpecialistAblationStats struct {
	AdmissionCalls     int `json:"admission_calls"`
	ValueCalls         int `json:"value_calls"`
	RestoreCalls       int `json:"restore_calls"`
	ArbiterCalls       int `json:"arbiter_calls"`
	ArbiterOverrides   int `json:"arbiter_overrides"`
	RestoreAbstentions int `json:"restore_abstentions"`
}

// AblationComparison compares two non-factorial experimental cells under frozen switches.
type AblationComparison struct {
	Name                string                   `json:"name"`
	TreatmentLabel      string                   `json:"treatment_label"`
	BaselineLabel       string                   `json:"baseline_label"`
	Exploratory         bool                     `json:"exploratory"`
	TreatmentMetrics    ScorecardMetrics         `json:"treatment_metrics"`
	BaselineMetrics     ScorecardMetrics         `json:"baseline_metrics"`
	Contrast            ContrastResult           `json:"contrast"`
	SpecialistTelemetry *SpecialistAblationStats `json:"specialist_telemetry,omitempty"`
}

// CohortVerdictInput supplies all §7.3 evidence needed to decide one cohort's verdict.
type CohortVerdictInput struct {
	CohortID                string
	Metering                MeteringClass
	SyntheticQualification  bool
	MinRootsPerCohort       int
	CallUnitTargetReduction float64
	TreatmentScorecard      ScorecardMetrics
	ReferenceScorecard      ScorecardMetrics
	PrimaryContrast         ContrastResult
	LearnedCompared         bool
	LearnedBeatsDet         bool
	DeterministicClearsAll  bool
}

// CohortVerdictDecision records the §7.3 release verdict and per-gate audit booleans.
type CohortVerdictDecision struct {
	CohortID               string        `json:"cohort_id"`
	Metering               MeteringClass `json:"metering_class"`
	Verdict                CohortVerdict `json:"verdict"`
	SyntheticQualification bool          `json:"synthetic_qualification"`
	HardInvariantsOK       bool          `json:"hard_invariants_ok"`
	TokenGateCleared       bool          `json:"token_gate_cleared"`
	CostOrCallGateCleared  bool          `json:"cost_or_call_gate_cleared"`
	Gen1AccGateCleared     bool          `json:"gen1_acceptance_gate_cleared"`
	EventualAccGateCleared bool          `json:"eventual_acceptance_gate_cleared"`
	LatencyP95GateCleared  bool          `json:"latency_p95_gate_cleared"`
	ResidentLatencyCleared bool          `json:"resident_latency_cleared"`
	Reasons                []string      `json:"reasons"`
}

// CohortReport bundles scorecards, factorial effects, contrasts, and verdict for one cohort.
type CohortReport struct {
	CohortID         string                 `json:"cohort_id"`
	Metering         MeteringClass          `json:"metering_class"`
	MatchedBlocks    int                    `json:"matched_blocks"`
	PrimaryContrast  ContrastResult         `json:"primary_contrast_h_vs_prod"`
	SecondaryHvsA    ContrastResult         `json:"secondary_contrast_h_vs_a"`
	FactorialEffects FactorialEffectsReport `json:"factorial_effects"`
	Verdict          CohortVerdictDecision  `json:"verdict"`
}

// ExperimentConfig configures an offline 8-arm factorial + ablation qualification run.
type ExperimentConfig struct {
	Seed                    uint64
	BlocksPerArchetype      int
	PolicyRevision          string
	Pricing                 *PriceSchedule
	BootstrapResamples      int
	Alpha                   float64
	Multiplicity            MultiplicityMethod
	MinRootsPerCohort       int
	CallUnitTargetReduction float64
	RunAblations            bool
	SpecialistHooks         *SpecialistAdviceHooks
	Fixtures                []SyntheticRootFixture
}

// FactorialExperimentReport is the top-level redacted output of RunFactorialExperiment.
type FactorialExperimentReport struct {
	SchemaVersion          string                 `json:"schema_version"`
	SyntheticQualification bool                   `json:"synthetic_qualification"`
	NotLiveCausalEvidence  bool                   `json:"not_live_causal_evidence"`
	LiveProviderCalls      int                    `json:"live_provider_calls"`
	QualificationNote      string                 `json:"qualification_note"`
	PolicyRevision         string                 `json:"policy_revision"`
	PriceRevision          string                 `json:"price_revision"`
	Manifest               FixturePanelManifest   `json:"manifest"`
	ArmOrderByBlock        map[string][]ArmID     `json:"arm_order_by_block"`
	Cells                  map[ArmID]CellResult   `json:"cells"`
	Ablations              []AblationComparison   `json:"ablations,omitempty"`
	OverallFactorial       FactorialEffectsReport `json:"overall_factorial"`
	Cohorts                []CohortReport         `json:"cohorts"`
	ReportDigest           string                 `json:"report_digest"`
}

// RunFactorialExperiment executes the full offline 8-arm factorial (A..H) plus
// ProductionRef and optional ablations over the deterministic synthetic panel.
func RunFactorialExperiment(cfg ExperimentConfig) (FactorialExperimentReport, error) {
	defs, err := TryF5ExpNormalizeConfig(
		cfg.Seed, int64(cfg.BlocksPerArchetype), strings.TrimSpace(cfg.PolicyRevision),
		int64(cfg.BootstrapResamples), cfg.Alpha, string(cfg.Multiplicity),
		int64(cfg.MinRootsPerCohort), cfg.CallUnitTargetReduction,
	)
	if err != nil {
		return FactorialExperimentReport{}, fmt.Errorf("%w: invalid experiment config: %v", ErrInvalidRecord, err)
	}
	cfg.Seed = defs.Seed
	cfg.BlocksPerArchetype = int(defs.BlocksPerArchetype)
	cfg.PolicyRevision = defs.PolicyRevision
	cfg.BootstrapResamples = int(defs.BootstrapResamples)
	cfg.Alpha = defs.Alpha
	cfg.Multiplicity = MultiplicityMethod(defs.Multiplicity)
	cfg.MinRootsPerCohort = int(defs.MinRootsPerCohort)
	cfg.CallUnitTargetReduction = defs.CallUnitTargetReduction
	if err := ValidateOpaqueToken("experiment.policy_revision", cfg.PolicyRevision, true); err != nil {
		return FactorialExperimentReport{}, err
	}
	if cfg.Pricing == nil {
		cfg.Pricing = DefaultExperimentPriceSchedule()
	}

	fixtures := cfg.Fixtures
	var manifest FixturePanelManifest
	if len(fixtures) == 0 {
		fixtures, manifest = BuildSyntheticFixturePanel(cfg.Seed, cfg.BlocksPerArchetype)
	} else {
		manifest = buildManifestFromFixtures(cfg.Seed, cfg.BlocksPerArchetype, fixtures)
	}

	allArms := AllArmIDs()
	cells := make(map[ArmID]CellResult, len(allArms))
	for _, arm := range allArms {
		mask, err := ArmMaskFor(arm)
		if err != nil {
			return FactorialExperimentReport{}, err
		}
		cells[arm] = CellResult{
			Spec: CellSpec{
				Label:        "arm_" + string(arm),
				Arm:          arm,
				Policy:       PolicyVariantJoint,
				Scorer:       ScorerVariantDeterministic,
				IsFactorial:  arm != ArmProductionRef,
				IsProduction: arm == ArmProductionRef,
			},
			Mask:         mask,
			ActionCounts: make(map[ActionKind]int),
		}
	}

	armOrderByBlock := make(map[string][]ArmID, len(fixtures))
	matchedBlocks := make([]MatchedBlockOutcomes, 0, len(fixtures))
	for bIdx, fx := range fixtures {
		order := RandomizedArmOrder(cfg.Seed, bIdx, allArms)
		armOrderByBlock[fx.BlockID] = order
		mb := MatchedBlockOutcomes{
			BlockID:   fx.BlockID,
			CohortID:  fx.CohortID,
			ClusterID: fx.TaskFamily,
			Metering:  fx.Metering,
			ByArm:     make(map[ArmID]RootRunOutcome, len(allArms)),
		}
		for _, arm := range order {
			c := cells[arm]
			out, err := executeRootInCell(fx, c.Spec, cfg.PolicyRevision, cfg.Pricing, nil)
			if err != nil {
				return FactorialExperimentReport{}, fmt.Errorf("root %s arm %s: %w", fx.RootID, arm, err)
			}
			c.Outcomes = append(c.Outcomes, out)
			for act, cnt := range out.ActionCounts {
				c.ActionCounts[act] += cnt
			}
			cells[arm] = c
			mb.ByArm[arm] = out
		}
		matchedBlocks = append(matchedBlocks, mb)
	}

	for _, arm := range allArms {
		c := cells[arm]
		c.Scorecard = AggregateScorecard(c.Outcomes)
		if err := VerifyArmAdherence(c); err != nil {
			return FactorialExperimentReport{}, err
		}
		cells[arm] = c
	}

	var ablations []AblationComparison
	var learnedBeatsByCohort map[string]bool
	var learnedCompared bool
	if cfg.RunAblations {
		abList, lBeatMap, err := runSeparateAblations(fixtures, cells[ArmH], cfg)
		if err != nil {
			return FactorialExperimentReport{}, err
		}
		ablations = abList
		learnedBeatsByCohort = lBeatMap
		learnedCompared = true
	}

	overallEffects := ComputeFactorialEffects(matchedBlocks, cfg.BootstrapResamples, cfg.Seed^0xfeedface)

	// Group matched blocks strictly by cohort so token-metered, call-metered,
	// and unknown cohorts are NEVER averaged together.
	byCohort := make(map[string][]MatchedBlockOutcomes)
	var cohortOrder []string
	for _, mb := range matchedBlocks {
		if _, ok := byCohort[mb.CohortID]; !ok {
			cohortOrder = append(cohortOrder, mb.CohortID)
		}
		byCohort[mb.CohortID] = append(byCohort[mb.CohortID], mb)
	}
	slices.Sort(cohortOrder)

	// Two-pass FWER multiplicity control:
	// Pass 1 computes each cohort's bootstrap one-sided composite gate p-value
	// (independent of alphabetical order). Pass 2 derives Holm step-down / Bonferroni
	// adjusted alphas sorted by p-value (stopping at the first non-rejection) and
	// recomputes one-sided bounds at the exact FWER-controlled alpha.
	familySize := len(cohortOrder)
	pass1PVals := make([]float64, familySize)
	cohortSeeds := make([]uint64, familySize)
	for i, cid := range cohortOrder {
		cBlocks := byCohort[cid]
		// Hash cohort ID so bootstrap draws are invariant to cohort list order.
		cohortSeeds[i] = cfg.Seed ^ fnv64a(cid)
		p1 := ComputePairedContrast(cBlocks, ArmH, ArmProductionRef, ContrastConfig{
			Label:                   "primary_H_vs_production_ref",
			Primary:                 true,
			Exploratory:             false,
			Resamples:               cfg.BootstrapResamples,
			Alpha:                   cfg.Alpha,
			Multiplicity:            MultiplicityBonferroni,
			FamilySize:              familySize,
			CallUnitTargetReduction: cfg.CallUnitTargetReduction,
			Seed:                    cohortSeeds[i] ^ 0x1234567,
		})
		pass1PVals[i] = p1.BootstrapGatePValue
	}
	adjAlphas, holmResults := HolmBoundAlphas(pass1PVals, cfg.Alpha, cfg.Multiplicity)

	cohorts := make([]CohortReport, 0, familySize)
	for i, cid := range cohortOrder {
		cBlocks := byCohort[cid]
		metering := cBlocks[0].Metering
		prim := ComputePairedContrast(cBlocks, ArmH, ArmProductionRef, ContrastConfig{
			Label:                   "primary_H_vs_production_ref",
			Primary:                 true,
			Exploratory:             false,
			Resamples:               cfg.BootstrapResamples,
			Alpha:                   cfg.Alpha,
			ExplicitAlpha:           adjAlphas[i],
			Multiplicity:            cfg.Multiplicity,
			FamilySize:              familySize,
			CallUnitTargetReduction: cfg.CallUnitTargetReduction,
			Seed:                    cohortSeeds[i] ^ 0x1234567,
		})
		if i < len(holmResults) {
			prim.HolmAdjustedPValue = holmResults[i].AdjustedPValue
			prim.HolmRejected = holmResults[i].Rejected
		}
		sec := ComputePairedContrast(cBlocks, ArmH, ArmA, ContrastConfig{
			Label:                   "secondary_H_vs_A",
			Primary:                 false,
			Exploratory:             true,
			Resamples:               cfg.BootstrapResamples,
			Alpha:                   cfg.Alpha,
			ExplicitAlpha:           adjAlphas[i],
			Multiplicity:            cfg.Multiplicity,
			FamilySize:              familySize,
			CallUnitTargetReduction: cfg.CallUnitTargetReduction,
			Seed:                    cohortSeeds[i] ^ 0x7654321,
		})
		cEffects := ComputeFactorialEffects(cBlocks, cfg.BootstrapResamples, cohortSeeds[i]^0x55aa55aa)

		hOuts := make([]RootRunOutcome, 0, len(cBlocks))
		refOuts := make([]RootRunOutcome, 0, len(cBlocks))
		for _, mb := range cBlocks {
			hOuts = append(hOuts, mb.ByArm[ArmH])
			refOuts = append(refOuts, mb.ByArm[ArmProductionRef])
		}
		hScore := AggregateScorecard(hOuts)
		refScore := AggregateScorecard(refOuts)

		// Compute DeterministicClearsAll directly from the deterministic ArmH vs production_ref gates.
		detVerdict := EvaluateCohortVerdict(CohortVerdictInput{
			CohortID:                cid,
			Metering:                metering,
			SyntheticQualification:  true,
			MinRootsPerCohort:       cfg.MinRootsPerCohort,
			CallUnitTargetReduction: cfg.CallUnitTargetReduction,
			TreatmentScorecard:      hScore,
			ReferenceScorecard:      refScore,
			PrimaryContrast:         prim,
			LearnedCompared:         false,
		})
		detClearsAll := detVerdict.AllPromotionGatesCleared()

		verdict := EvaluateCohortVerdict(CohortVerdictInput{
			CohortID:                cid,
			Metering:                metering,
			SyntheticQualification:  true,
			MinRootsPerCohort:       cfg.MinRootsPerCohort,
			CallUnitTargetReduction: cfg.CallUnitTargetReduction,
			TreatmentScorecard:      hScore,
			ReferenceScorecard:      refScore,
			PrimaryContrast:         prim,
			LearnedCompared:         learnedCompared,
			LearnedBeatsDet:         learnedBeatsByCohort[cid],
			DeterministicClearsAll:  detClearsAll,
		})

		cohorts = append(cohorts, CohortReport{
			CohortID:         cid,
			Metering:         metering,
			MatchedBlocks:    len(cBlocks),
			PrimaryContrast:  prim,
			SecondaryHvsA:    sec,
			FactorialEffects: cEffects,
			Verdict:          verdict,
		})
	}

	report := FactorialExperimentReport{
		SchemaVersion:          ExperimentSchemaVersion,
		SyntheticQualification: true,
		NotLiveCausalEvidence:  true,
		LiveProviderCalls:      0,
		QualificationNote:      "offline deterministic synthetic qualification only; verifies arm masks, invariants, accounting, and statistical plumbing; zero live provider calls; not causal production evidence",
		PolicyRevision:         cfg.PolicyRevision,
		PriceRevision:          cfg.Pricing.PriceRevision,
		Manifest:               manifest,
		ArmOrderByBlock:        armOrderByBlock,
		Cells:                  cells,
		Ablations:              ablations,
		OverallFactorial:       overallEffects,
		Cohorts:                cohorts,
	}
	if digest, err := canonicalSHA256(report); err == nil {
		report.ReportDigest = digest
	}
	return report, nil
}

func buildManifestFromFixtures(seed uint64, bpa int, fixtures []SyntheticRootFixture) FixturePanelManifest {
	m := FixturePanelManifest{
		SchemaVersion: ExperimentSchemaVersion, SyntheticQualification: true, NotLiveCausalEvidence: true,
		Seed: seed, BlocksPerArchetype: bpa, TotalRoots: len(fixtures),
		ArchetypeCounts: make(map[WorkloadArchetype]int), MeteringCohorts: make(map[MeteringClass]int),
	}
	famSeen := make(map[string]bool)
	for off := 0; off < len(fixtures); off += 256 {
		end := min(len(fixtures), off+256)
		chunk := make([]FixtureMetaIn, end-off)
		for i, fx := range fixtures[off:end] {
			m.ArchetypeCounts[fx.Archetype]++
			m.MeteringCohorts[fx.Metering]++
			if fx.HeldOutFamily {
				famSeen[fx.TaskFamily] = true
			}
			chunk[i] = FixtureMetaIn{
				HeldOutFamily: fx.HeldOutFamily, HeldOutInstance: fx.HeldOutInstance,
				HasLateConstraint30: fx.HasLateConstraint30Turn, HasHiddenChecks: fx.HasHiddenChecks,
				LowReuse: fx.ReuseProfile == ReuseProfileLow, RepeatedVersions: fx.RepeatedVersions,
				InterruptedRequest: fx.InterruptedRequest, ForcedColdStart: fx.ForcedColdStart,
			}
		}
		cnt := mustExpF5(TryF5ExpCountManifestChunk(chunk))
		m.HeldOutFamilyRoots += int(cnt.HeldOutFamilyRoots)
		m.HeldOutInstanceRoots += int(cnt.HeldOutInstanceRoots)
		m.LateConstraint30Roots += int(cnt.LateConstraint30Roots)
		m.HiddenCheckRoots += int(cnt.HiddenCheckRoots)
		m.LowReuseRoots += int(cnt.LowReuseRoots)
		m.HighReuseRoots += int(cnt.HighReuseRoots)
		m.RepeatedVersionRoots += int(cnt.RepeatedVersionRoots)
		m.InterruptedRequestRoots += int(cnt.InterruptedRequestRoots)
		m.ForcedColdStartRoots += int(cnt.ForcedColdStartRoots)
	}
	for f := range famSeen {
		m.HeldOutFamilies = append(m.HeldOutFamilies, f)
	}
	slices.Sort(m.HeldOutFamilies)
	if digest, err := canonicalSHA256(fixtures); err == nil {
		m.PanelDigest = digest
	}
	return m
}

func runSeparateAblations(fixtures []SyntheticRootFixture, armHCell CellResult, cfg ExperimentConfig) ([]AblationComparison, map[string]bool, error) {
	maskH, _ := ArmMaskFor(ArmH)
	specs := mustExpF5(TryF5ExpAblationCellSpecs())
	out := make([]AblationComparison, 0, len(specs))
	learnedBeatsByCohort := make(map[string]bool)
	for idx, sp := range specs {
		cSpec := CellSpec{
			Label: sp.Label, Arm: ArmH, Policy: PolicyVariant(sp.Policy),
			Scorer: ScorerVariant(sp.Scorer), AffinityOn: sp.AffinityOn, AblationGroup: sp.AblationGroup,
		}
		abCell := CellResult{Spec: cSpec, Mask: maskH, ActionCounts: make(map[ActionKind]int)}
		blocks := make([]MatchedBlockOutcomes, 0, len(fixtures))
		var specStats SpecialistAblationStats
		for i, fx := range fixtures {
			o, err := executeRootInCell(fx, cSpec, cfg.PolicyRevision, cfg.Pricing, cfg.SpecialistHooks)
			if err != nil {
				return nil, nil, fmt.Errorf("ablation %s root %s: %w", sp.Name, fx.RootID, err)
			}
			abCell.Outcomes = append(abCell.Outcomes, o)
			for act, cnt := range o.ActionCounts {
				abCell.ActionCounts[act] += cnt
			}
			specStats.AdmissionCalls += o.LearnedAdmissionCalls
			specStats.ValueCalls += o.LearnedValueCalls
			specStats.RestoreCalls += o.LearnedRestoreCalls
			specStats.ArbiterCalls += o.LearnedArbiterCalls
			specStats.ArbiterOverrides += o.LearnedArbiterOverrides
			specStats.RestoreAbstentions += o.LearnedRestoreAbstains
			armHOut, armAOut := o, armHCell.Outcomes[i]
			if sp.BaseIsTreatment {
				armHOut, armAOut = armHCell.Outcomes[i], o
			}
			blocks = append(blocks, MatchedBlockOutcomes{
				BlockID: fx.BlockID, CohortID: fx.CohortID, ClusterID: fx.TaskFamily, Metering: fx.Metering,
				ByArm: map[ArmID]RootRunOutcome{ArmH: armHOut, ArmA: armAOut},
			})
		}
		abCell.Scorecard = AggregateScorecard(abCell.Outcomes)
		if err := VerifyArmAdherence(abCell); err != nil {
			return nil, nil, err
		}
		treatLabel, baseLabel, treatMetrics, baseMetrics := cSpec.Label, armHCell.Spec.Label, abCell.Scorecard, armHCell.Scorecard
		if sp.BaseIsTreatment {
			treatLabel, baseLabel, treatMetrics, baseMetrics = armHCell.Spec.Label, cSpec.Label, armHCell.Scorecard, abCell.Scorecard
		}
		contrast := ComputePairedContrast(blocks, ArmH, ArmA, ContrastConfig{
			Label: sp.Name, Exploratory: true, Resamples: cfg.BootstrapResamples, Alpha: cfg.Alpha,
			Multiplicity: MultiplicityNone, FamilySize: 1, Seed: cfg.Seed ^ uint64((idx+11)*0x45d9f3b),
		})
		var telePtr *SpecialistAblationStats
		if sp.Name == "learned_vs_deterministic" {
			cp := specStats
			telePtr = &cp
			byCohort := make(map[string][]MatchedBlockOutcomes)
			for _, mb := range blocks {
				byCohort[mb.CohortID] = append(byCohort[mb.CohortID], mb)
			}
			for cid, cBlocks := range byCohort {
				lOuts, dOuts := make([]RootRunOutcome, 0, len(cBlocks)), make([]RootRunOutcome, 0, len(cBlocks))
				for _, mb := range cBlocks {
					lOuts = append(lOuts, mb.ByArm[ArmH])
					dOuts = append(dOuts, mb.ByArm[ArmA])
				}
				lSc, dSc := AggregateScorecard(lOuts), AggregateScorecard(dOuts)
				cCon := ComputePairedContrast(cBlocks, ArmH, ArmA, ContrastConfig{
					Label: "learned_vs_det_" + cid, Exploratory: true, Resamples: cfg.BootstrapResamples, Alpha: cfg.Alpha,
					Multiplicity: MultiplicityNone, FamilySize: 1, Seed: cfg.Seed ^ fnv64a(cid) ^ 0x45d9f3b,
				})
				beats, err := TryF5ExpEvaluateLearnedBeatsDet(
					lSc.HardInvariants.AllClean(), lSc.Reliability.DecisionWarmP95Us,
					int64(lSc.EvictionRegret.MissingContextFailures), int64(dSc.EvictionRegret.MissingContextFailures),
					cCon.TokenReductionPoint, cCon.EventualAccDiffPoint,
				)
				if err != nil {
					return nil, nil, err
				}
				learnedBeatsByCohort[cid] = beats
			}
		}
		out = append(out, AblationComparison{
			Name: sp.Name, TreatmentLabel: treatLabel, BaselineLabel: baseLabel, Exploratory: true,
			TreatmentMetrics: treatMetrics, BaselineMetrics: baseMetrics, Contrast: contrast, SpecialistTelemetry: telePtr,
		})
	}
	return out, learnedBeatsByCohort, nil
}

func executeRootInCell(
	fx SyntheticRootFixture,
	cell CellSpec,
	policyRev string,
	pricing *PriceSchedule,
	hooks *SpecialistAdviceHooks,
) (RootRunOutcome, error) {
	mask, err := ArmMaskFor(cell.Arm)
	if err != nil {
		return RootRunOutcome{}, err
	}
	if err := mask.Validate(); err != nil {
		return RootRunOutcome{}, err
	}

	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	scopeID := OpaqueToken("scope", fx.RootID, true)
	caps := NewHostCapabilities(fx.HostSurface, "worker")
	caps.ObserveTurn = true
	caps.ObserveUsage = true
	caps.AdmitOwned = true
	caps.ProjectMessages = true
	caps.RestoreRef = true
	caps.NativeCompact = cell.IsProduction
	caps.VerifyEffect = true

	inv := NewMemoryInventory(DefaultMemoryPolicyConfig())
	store := NewMemoryBackingStore()
	liveIdx := NewLivenessIndex()
	regret := NewRegretTracker()
	norm := NewUsageNormalizer(pricing)
	amp := NewAmplificationLedger(scopeID)
	solver := NewJointSolver()
	detScorer := DeterministicValueScorer{MinCertainty: 0.50}

	vocabDigest := VocabularyDigest()
	admitPolicy, err := NewAdmissionPolicy(policyRev, ModeExperiment, mask, caps)
	if err != nil {
		return RootRunOutcome{}, err
	}
	rolloutCfg := DefaultRolloutConfig()
	rolloutCfg.Mode = ModeExperiment
	rolloutCfg.PolicyRevision = policyRev
	rolloutCfg.Toggles = FeatureToggles{
		Admission:         mask.Admission,
		Projection:        mask.ContextManage,
		NativeCompact:     cell.IsProduction,
		RestorationAdvice: true,
		JointDecisions:    cell.Policy == PolicyVariantJoint && mask.ModelTaper && mask.ContextManage,
		Affinity:          cell.AffinityOn,
	}
	rollout, err := NewRolloutController(rolloutCfg)
	if err != nil {
		return RootRunOutcome{}, err
	}

	// Pin turn-1 authoritative L0 constraint so turn-30 late-constraint check verifies zero lost pins.
	pinHandle := ScopeHandle{
		HandleID:      fmt.Sprintf("hdl_pin_%s", fx.BlockID),
		ScopeID:       scopeID,
		SourceKind:    "instructions",
		SourceVersion: 1,
		OriginRole:    "coordinator",
		Purpose:       "task_execution",
		Trust:         TrustAuthoritative,
	}
	pinMeta := BlockMeta{
		BlockID:          fmt.Sprintf("blk_pin_%s", fx.BlockID),
		Scope:            pinHandle,
		SourceKind:       "instructions",
		SourceVersion:    1,
		Role:             "coordinator",
		OriginalPosition: 0,
		ProtocolGroupID:  "grp_pin",
		TokenEstimate:    fx.SystemToolsPrefixTokens,
		TokenProvenance:  TokenProvExactProvider,
		FirstSeenTurn:    1,
		LastSeenTurn:     1,
		FirstSeenAt:      t0,
		LastSeenAt:       t0,
		PinReasons:       []string{"goal_constraint", "late_turn_invariant"},
		Tier:             TierL0,
		Liveness:         LivenessPinned,
		Freshness:        1,
		RestoreAvailable: true,
		Trust:            TrustAuthoritative,
	}
	inv, err = inv.PutBlock(pinMeta, "src_pin")
	if err != nil {
		return RootRunOutcome{}, err
	}
	if err := liveIdx.UpsertBlock(pinMeta, "src_pin", "task_"+fx.BlockID, 1); err != nil {
		return RootRunOutcome{}, err
	}
	if err := amp.RecordFirstIncluded(pinMeta.BlockID, pinMeta.SourceVersion, pinMeta.TokenEstimate, pinMeta.TokenEstimate); err != nil {
		return RootRunOutcome{}, err
	}

	outcome := RootRunOutcome{
		RootID:        fx.RootID,
		BlockID:       fx.BlockID,
		CohortID:      fx.CohortID,
		ClusterID:     fx.TaskFamily,
		Archetype:     fx.Archetype,
		Metering:      fx.Metering,
		HeldOutFamily: fx.HeldOutFamily,
		Arm:           cell.Arm,
		CellLabel:     cell.Label,
		ActionCounts:  make(map[ActionKind]int),
	}

	// Separate affinity evaluation (only when AffinityOn == true, outside A..H factorial cells).
	var affinitySavedTokens int64
	var affinitySavedMs float64
	if cell.AffinityOn && len(fx.Workers) > 0 {
		ranker := NewAffinityRanker(AffinityConfig{Mode: AffinityModeActivePlacement})
		affRes, affErr := ranker.Rank(AffinityRequest{
			TaskID:                "task_" + fx.BlockID,
			TaskScopeID:           scopeID,
			TargetRole:            "worker",
			EvidenceAvailable:     true,
			RequiredArtifacts:     fx.RequiredArtifacts,
			RequiredPathSummaries: []string{"mod_core"},
			Candidates:            fx.Workers,
		})
		if affErr == nil && affRes.Recommended != nil && affRes.Recommended.OverlapTokens > 0 {
			affinitySavedTokens = affRes.Recommended.OverlapTokens / 2
			affinitySavedMs = 120.0
		}
	}

	currentModel := fx.BaseModel
	currentEffort := "high"
	var lastModelSwitchTurn uint64
	var lastContextTurn uint64
	var lastProdCompactTurn uint64
	blockByTurn := make(map[uint64]BlockMeta, len(fx.Turns))
	blockSourceKey := make(map[string]string, len(fx.Turns))
	seenVersionBySource := make(map[string]uint64)
	var prevResidentTokens int64 = pinMeta.TokenEstimate
	var prevCacheWarm bool = fx.InitialCache == CacheContinuityWarm

	for _, ts := range fx.Turns {
		now := t0.Add(time.Duration(ts.Turn) * 2 * time.Second)
		blkID := fmt.Sprintf("blk_%s_t%02d", fx.BlockID, ts.Turn)
		grpID := fmt.Sprintf("grp_%02d", ts.Turn)
		hdl := ScopeHandle{
			HandleID:      fmt.Sprintf("hdl_%s_t%02d", fx.BlockID, ts.Turn),
			ScopeID:       scopeID,
			SourceKind:    string(ts.ToolKind),
			SourceVersion: ts.SourceVersion,
			OriginRole:    "worker",
			Purpose:       "task_execution",
			Trust:         TrustObserved,
			ExpiresAt:     now.Add(2 * time.Hour),
		}
		if ts.Recoverable {
			_ = store.Put(hdl, ts.SourceVersion, []byte(fmt.Sprintf("payload_%s_v%d", ts.SourceKey, ts.SourceVersion)))
			_ = rollout.RegisterHandle(hdl)
		}

		// Track repeated source versions and mark stale versions historical.
		if prevVer, seen := seenVersionBySource[ts.SourceKey]; seen && ts.SourceVersion > prevVer {
			inv, _ = inv.MarkSourceUpdated(ts.SourceKey, ts.SourceVersion)
			liveIdx.OnFileUpdated(ts.SourceKey, ts.SourceVersion)
		}
		seenVersionBySource[ts.SourceKey] = ts.SourceVersion

		// 1) Pre-inclusion admission (Arm D, F, G, H).
		admittedTokens := ts.RawTokens
		outcome.EligibleOriginalTokens += ts.RawTokens
		shortened := false
		admitSnap := buildExperimentSnapshot(fx, scopeID, policyRev, currentModel, vocabDigest, mask, ts.Turn, prevResidentTokens, now, TriggerPreInclusion)
		if mask.Admission {
			allowAdmit := true
			if cell.Scorer == ScorerVariantLearned {
				outcome.LearnedAdmissionCalls++
				if hooks != nil && hooks.Admission != nil {
					allowAdmit, _ = hooks.Admission(ts.ToolKind, ts.RawTokens, fx.ElasticTargetTokens, ts.Recoverable)
				} else {
					allowAdmit = ts.RawTokens >= 6000 && ts.Recoverable
				}
			}
			if allowAdmit {
				admitReq := buildSyntheticAdmissionRequest(ts, &hdl, blkID, grpID)
				prevStart := time.Now()
				preview, aErr := EvaluateAdmission(admitPolicy, admitSnap, AdmissionLiveState{}, admitReq)
				outcome.ProjectionLatenciesUs = append(outcome.ProjectionLatenciesUs, float64(time.Since(prevStart).Microseconds()))
				if aErr == nil {
					act := preview.Decision.SelectedCandidate.Action
					if !mask.AllowsAction(act) {
						outcome.HardInvariants.ArmAdherenceViolations++
					} else {
						outcome.ActionCounts[act]++
						outcome.ProposedActions++
						outcome.ConfirmedActions++
					}
					if preview.Mutated && preview.Result.Shortened {
						admittedTokens, err = TryF5ExpPlanAdmittedTokens(string(ts.ToolKind), ts.RawTokens, preview.Result.ProjectedTokens, ts.RepeatedRead)
						if err != nil {
							return RootRunOutcome{}, err
						}
						shortened = true
						outcome.ShortenedGroups++
					}
				}
			}
		}
		outcome.FirstIncludedTokens += admittedTokens

		blkMeta := BlockMeta{
			BlockID:          blkID,
			Scope:            hdl,
			SourceKind:       string(ts.ToolKind),
			SourceVersion:    ts.SourceVersion,
			Role:             "worker",
			OriginalPosition: int(ts.Turn),
			ProtocolGroupID:  grpID,
			TokenEstimate:    admittedTokens,
			TokenProvenance:  TokenProvExactProvider,
			FirstSeenTurn:    ts.Turn,
			LastSeenTurn:     ts.Turn,
			LastExplicitUse:  ts.Turn,
			FirstSeenAt:      now,
			LastSeenAt:       now,
			Tier:             TierL1,
			Liveness:         LivenessLive,
			Freshness:        1,
			RestoreAvailable: ts.Recoverable,
			Trust:            TrustObserved,
			Shortened:        shortened,
			OriginalTokens:   ts.RawTokens,
		}
		inv, err = inv.PutBlock(blkMeta, ts.SourceKey)
		if err != nil {
			return RootRunOutcome{}, err
		}
		if nextInv, gErr := inv.RegisterGroup(ProtocolGroup{
			GroupID:           grpID,
			BlockIDs:          []string{blkID},
			ExpectedResponses: 1,
			ReceivedResponses: 1,
			Complete:          true,
		}); gErr == nil {
			inv = nextInv
		}
		stepTaskID := fmt.Sprintf("step_%s_%02d", fx.BlockID, ts.Turn)
		_ = liveIdx.UpsertBlock(blkMeta, ts.SourceKey, stepTaskID, 1)
		_ = liveIdx.AddConsumerEdge(ConsumerEdge{
			BlockID:        blkID,
			TaskID:         stepTaskID,
			TaskGeneration: 1,
			Active:         true,
		})
		blockByTurn[ts.Turn] = blkMeta
		blockSourceKey[blkID] = ts.SourceKey

		// Mark earlier completed groups dormant once 3+ turns old (unless pinned or under dissent).
		if ts.Turn > 3 {
			oldStepTaskID := fmt.Sprintf("step_%s_%02d", fx.BlockID, ts.Turn-3)
			_ = liveIdx.FinishConsumer(oldStepTaskID, 1)
		}
		if ts.TriggersDissent {
			liveIdx.OnDissent(stepTaskID, 1)
			outcome.WitnessDissent = true
		}

		// Handle restore if an earlier shortened/demoted block is needed on this turn.
		var restoreTokensThisTurn int64
		if ts.NeedsEarlierRestoreTurn > 0 {
			if targetBlk, ok := blockByTurn[ts.NeedsEarlierRestoreTurn]; ok {
				outcome.LaterExplicitRefs++
				if rec, exists := inv.Get(targetBlk.BlockID); exists && (rec.Meta.Tier == TierL2 || rec.Meta.Tier == TierL3 || rec.Meta.Shortened) {
					doRestore := true
					if cell.Scorer == ScorerVariantLearned {
						outcome.LearnedRestoreCalls++
						var restoreAdv bool
						var restoreConf float64
						if hooks != nil && hooks.Restore != nil {
							restoreAdv, restoreConf = hooks.Restore(rec.MissCount, false, true, true)
						} else {
							restoreAdv = rec.MissCount > 0 || ts.TriggersDissent || rec.Meta.Shortened || rec.Meta.Tier == TierL3
							restoreConf = 0.78
						}
						// Confident learned abstention skips proactive restore and records regret.
						if !restoreAdv && restoreConf >= 0.50 {
							doRestore = false
							outcome.LearnedRestoreAbstains++
							_ = regret.ObserveAccess(RestoreObservation{
								BlockID:                targetBlk.BlockID,
								SourceKey:              blockSourceKey[targetBlk.BlockID],
								SourceVersion:          targetBlk.SourceVersion,
								ObservedTurn:           ts.Turn,
								ExactVersion:           true,
								VerifiedMissingContext: true,
								AdmissionMiss:          rec.Meta.Shortened,
							})
						}
					}
					if doRestore {
						rStart := time.Now()
						nextInv, res, rErr := inv.Restore(RestoreRequest{
							Now:                   now,
							BlockID:               targetBlk.BlockID,
							ExpectedSourceVersion: targetBlk.SourceVersion,
							Authz: AuthzContext{
								Now:           now,
								CallerScopeID: scopeID,
								CallerRole:    "worker",
								CallerPurpose: "task_execution",
							},
							CurrentTurn: ts.Turn,
							Reason:      ReasonRestoreRequested,
						}, store)
						rLat := time.Since(rStart)
						if rErr == nil && res.ExactVersionMatched {
							inv = nextInv
							outcome.ExpansionRequests++
							outcome.ActionCounts[ActionRestore]++
							restoreTokensThisTurn += res.CostTokens
							outcome.RestoreTokens += res.CostTokens
							outcome.RestoreLatencyMs += float64(rLat.Microseconds()) / 1000.0
							_ = regret.ObserveAccess(RestoreObservation{
								BlockID:           targetBlk.BlockID,
								SourceKey:         blockSourceKey[targetBlk.BlockID],
								SourceVersion:     targetBlk.SourceVersion,
								ObservedTurn:      ts.Turn,
								ExactVersion:      true,
								HarmlessRetrieval: true,
								RestoreTokens:     res.CostTokens,
								RestoreLatency:    rLat,
							})
						}
					}
				}
			}
		}

		// Compute current active working-set tokens & serialized block layout.
		records := inv.OrderedRecords()
		var residentTokens int64
		var demotableBlockIDs []string
		var demotableTokens int64
		serBlocks := make([]SerializedBlock, 0, len(records))
		for _, rec := range records {
			if rec.Meta.Tier == TierL3 {
				continue
			}
			residentTokens += rec.Meta.TokenEstimate
			serBlocks = append(serBlocks, SerializedBlock{
				BlockID: rec.Meta.BlockID,
				Tokens:  rec.Meta.TokenEstimate,
				Tier:    rec.Meta.Tier,
				Pinned:  rec.Meta.Tier == TierL0,
			})
			if rec.Meta.Tier != TierL0 && ts.Turn >= rec.Meta.FirstSeenTurn+2 && rec.Meta.RestoreAvailable && !ts.TriggersDissent {
				le, _ := liveIdx.Entry(rec.Meta.BlockID)
				feats := ExtractBlockFeatures(rec.Meta, &le, FeatureContext{
					CurrentTurn:        ts.Turn,
					TotalHistoryTokens: max(int64(1), residentTokens),
					PhaseRank:          2,
					InventoryComplete:  true,
				})
				var valScore BlockValueScore
				if cell.Scorer == ScorerVariantLearned {
					outcome.LearnedValueCalls++
					if hooks != nil && hooks.Value != nil {
						valScore = hooks.Value(feats)
					} else {
						valScore = detScorer.ScoreBlock(feats)
					}
				} else {
					valScore = detScorer.ScoreBlock(feats)
				}
				if valScore.ReuseProb4 < 0.72 || residentTokens > fx.ElasticTargetTokens {
					demotableBlockIDs = append(demotableBlockIDs, rec.Meta.BlockID)
					demotableTokens += rec.Meta.TokenEstimate
				}
			}
		}
		if affinitySavedTokens > 0 && ts.Turn == 1 {
			residentTokens = max(fx.SystemToolsPrefixTokens, residentTokens-affinitySavedTokens)
		}

		// 2) Post-turn / tool-group decision (measured separately from snapshot/rendering).
		selectedAction := ActionKeep
		var projectedAfterTokens int64 = residentTokens
		var cacheRewritten bool
		var summaryCallTokens int64

		if cell.IsProduction {
			decStart := time.Now()
			pc, pcErr := TryF5ExpPlanProductionCompactStep(fx.Metering == MeteringCall, ts.Turn, lastProdCompactTurn, residentTokens, fx.SystemToolsPrefixTokens, int64(len(demotableBlockIDs)))
			if pcErr != nil {
				return RootRunOutcome{}, pcErr
			}
			if pc.Compact {
				selectedAction = ActionCompact
				lastProdCompactTurn = ts.Turn
				summaryCallTokens = pc.SummaryCallTokens
				projectedAfterTokens = pc.ProjectedAfterTokens
				cacheRewritten = true
				outcome.CheckpointOverheadMs += pc.CheckpointOverheadMs
			}
			outcome.DecisionLatenciesUs = append(outcome.DecisionLatenciesUs, float64(time.Since(decStart).Nanoseconds())/1000.0)
		} else {
			remTurns := max(int64(1), int64(len(fx.Turns))-int64(ts.Turn))
			snap := buildExperimentSnapshot(fx, scopeID, policyRev, currentModel, vocabDigest, mask, ts.Turn, residentTokens, now, TriggerToolGroupDone)
			f5Opts, optErr := TryF5ExpPlanJointCandidates(JointCandidatesIn{
				ModelTaper: mask.ModelTaper, ContextManage: mask.ContextManage, IsJointPolicy: cell.Policy == PolicyVariantJoint,
				IsTokenMetered: fx.Metering == MeteringToken, CurrentModel: currentModel, TaperModel: fx.TaperModel,
				CurrentEffort: currentEffort, Turn: ts.Turn, DemotableCount: int64(len(demotableBlockIDs)),
				DemotableTokens: demotableTokens, SysPrefix: fx.SystemToolsPrefixTokens, Interrupted: ts.InterruptedRequest,
			})
			if optErr != nil {
				return RootRunOutcome{}, optErr
			}
			opts := make([]JointOption, len(f5Opts))
			for oi, o := range f5Opts {
				opts[oi] = JointOption{
					CandidateID: o.CandidateId, Action: ActionKind(o.Action), TargetModel: o.TargetModel, TargetEffort: o.TargetEffort,
					TokensRemoved: o.TokensRemoved, SharedPrefixPreserved: o.SharedPrefixPreserved, Confidence: o.Confidence,
				}
			}

			// Mark changed serialized blocks for accurate single-charge cache rewrite accounting.
			if len(demotableBlockIDs) > 0 && len(serBlocks) > 1 {
				serBlocks[1].Changed = true
			}
			decStart := time.Now()
			res, sErr := solver.Solve(JointSolveRequest{
				Snapshot:                snap,
				Capabilities:            caps,
				Pricing:                 pricing,
				CurrentModel:            currentModel,
				CurrentEffort:           currentEffort,
				CurrentContextTokens:    residentTokens,
				ExpectedOutputTokens:    ts.OutputTokens + ts.ThinkingTokens,
				Metering:                fx.Metering,
				CacheState:              ts.CacheState,
				SystemToolsPrefixTokens: fx.SystemToolsPrefixTokens,
				SerializedBlocks:        serBlocks,
				RemainingCalls:          Int64Range{Min: max(int64(1), remTurns-1), Max: remTurns + 2},
				BreakEvenMargin:         DefaultBreakEvenMargin,
				CoverageComplete:        true,
				RestoreAvailable:        ts.Recoverable,
				CurrentTurn:             ts.Turn,
				LastModelSwitchTurn:     lastModelSwitchTurn,
				LastContextTurn:         lastContextTurn,
				ModelCooldownTurns:      2,
				ContextCooldownTurns:    1,
				MaxModelSwitches:        3,
				Options:                 opts,
				Now:                     now,
			})
			if sErr == nil {
				selectedAction = res.Decision.SelectedCandidate.Action
				if cell.Scorer == ScorerVariantLearned && selectedAction != ActionKeep {
					outcome.LearnedArbiterCalls++
					var preferJoint bool
					var arbConf float64
					if hooks != nil && hooks.Arbiter != nil {
						bits := armMaskBits(mask)
						preferJoint, arbConf = hooks.Arbiter(bits, mask.ModelTaper, mask.ContextManage, mask.Admission, res.Selected.BreakEvenRatio)
					} else {
						preferJoint = res.Selected.BreakEvenRatio >= 1.25 && mask.ModelTaper && mask.ContextManage
						arbConf = 0.80
					}
					evalIn := make([]EvalCandIn, 0, min(len(res.Evaluated), 16))
					for _, ec := range res.Evaluated {
						if len(evalIn) >= 16 {
							break
						}
						evalIn = append(evalIn, EvalCandIn{
							Action: string(ec.Candidate.Action), Eligible: ec.Eligible,
							PassedBreakEven: ec.PassedBreakEven, TotalUnits: ec.Candidate.EstimatedCost.TotalUnits,
						})
					}
					ov, ovErr := TryF5ExpApplyLearnedArbiterOverride(
						string(selectedAction), preferJoint, arbConf,
						mask.ModelTaper, mask.ContextManage, mask.Admission, cell.Policy == PolicyVariantJoint, evalIn,
					)
					if ovErr != nil {
						return RootRunOutcome{}, ovErr
					}
					if ov.Overridden {
						selectedAction = ActionKind(ov.SelectedAction)
						outcome.LearnedArbiterOverrides++
					}
				}
			}
			// Strictly enforce Fari ArmMask on proposed & dispatched action.
			if !mask.AllowsAction(selectedAction) {
				outcome.HardInvariants.ArmAdherenceViolations++
				selectedAction = ActionKeep
			}
			outcome.DecisionLatenciesUs = append(outcome.DecisionLatenciesUs, float64(time.Since(decStart).Nanoseconds())/1000.0)

			// Independent-policy ablation: when M and C run without joint coordination,
			// M switches first (rewriting cache once) and C projects separately on the next
			// pass (paying an extra cache rewrite penalty on warm streams).
			if cell.Policy == PolicyVariantIndependent && selectedAction == ActionChangeModel && mask.ContextManage && len(demotableBlockIDs) > 0 {
				cacheRewritten = true
			}

			switch selectedAction {
			case ActionChangeModel:
				currentModel = fx.TaperModel
				currentEffort = "medium"
				lastModelSwitchTurn = ts.Turn
				cacheRewritten = true
			case ActionProject, ActionDemote, ActionJointTransition:
				var demotedTok int64
				inv, demotedTok = demoteDormantGroups(inv, regret, fx.BlockID, ts.Turn, demotableBlockIDs, blockSourceKey)
				if demotedTok > 0 {
					lastContextTurn = ts.Turn
					projectedAfterTokens = max(fx.SystemToolsPrefixTokens+1000, residentTokens-demotedTok)
					cacheRewritten = true
				}
				if selectedAction == ActionJointTransition {
					currentModel = fx.TaperModel
					currentEffort = "medium"
					lastModelSwitchTurn = ts.Turn
					cacheRewritten = true
				}
			}
		}

		outcome.ActionCounts[selectedAction]++
		outcome.ProposedActions++
		if selectedAction == ActionKeep || selectedAction == ActionDefer {
			outcome.NoOpDecisions++
		} else {
			outcome.ConfirmedActions++
		}

		// Record first-included tokens and normalized provider usage without double-counting.
		if err := amp.RecordFirstIncluded(blkMeta.BlockID, blkMeta.SourceVersion, blkMeta.TokenEstimate, projectedAfterTokens); err != nil {
			return RootRunOutcome{}, err
		}
		tu, tuErr := TryF5ExpComputeTurnUsageAndLatency(TurnUsageIn{
			ProjectedAfterTokens: projectedAfterTokens, RestoreTokens: restoreTokensThisTurn, SummaryCallTokens: summaryCallTokens,
			PrevResidentTokens: prevResidentTokens, SysPrefixTokens: fx.SystemToolsPrefixTokens, Turn: ts.Turn,
			PrevCacheWarm: prevCacheWarm, ForcedColdStart: ts.ForcedColdStart, CacheRewritten: cacheRewritten,
			InterruptedRequest: ts.InterruptedRequest, IsIndependentPolicy: cell.Policy == PolicyVariantIndependent,
			SelectedCompact: selectedAction == ActionCompact, BaseLatencyMs: ts.BaseLatencyMs,
		})
		if tuErr != nil {
			return RootRunOutcome{}, tuErr
		}
		if tu.KvRetentionKnown {
			outcome.KVRetentionKnown = true
			outcome.AttributableCacheReads += tu.CacheRead
			outcome.ReusablePrefixTokens += tu.ReusablePrefix
		}
		outcome.GlobalPrefixTokens += fx.SystemToolsPrefixTokens

		uc := UsageCounter{
			ScopeID: scopeID, SessionIncarnation: "sess_" + fx.BlockID, Model: currentModel, Metering: fx.Metering,
			ProviderCacheObserved: tu.CacheRead > 0, PromptTokens: Int64Ptr(tu.EffectiveInput),
			CacheReadTokens: Int64Ptr(tu.CacheRead), CacheWriteTokens: Int64Ptr(tu.CacheWrite),
			CompletionTokens: Int64Ptr(ts.OutputTokens + ts.ThinkingTokens), ThinkingTokens: Int64Ptr(ts.ThinkingTokens),
			CallCount: Int64Ptr(tu.CallsThisTurn), TotalsIncludeCached: BoolPtr(true),
			TotalsIncludeThinking: BoolPtr(true), UntrackedProviderPrefixTokens: Int64Ptr(fx.SystemToolsPrefixTokens),
		}
		nu, nErr := norm.Normalize(uc)
		if nErr != nil {
			return RootRunOutcome{}, nErr
		}
		if err := amp.RecordRequest(nu); err != nil {
			return RootRunOutcome{}, err
		}
		outcome.ProcessedTokens += nu.ProcessedTokens
		outcome.VisibleInputTokens += nu.TotalInputTokens
		outcome.UntrackedPrefixTokens += nu.UntrackedPrefixTokens
		outcome.CallQuotaUnits += nu.BillableCalls
		if nu.SavingsKnown {
			outcome.EstimatedCostUSD += nu.EstimatedCostUSD
			outcome.CostKnown = true
		}
		outcome.EndToEndLatencyMs += tu.TurnLatencyMs

		// Verify turn-30 late constraint pin survival!
		if ts.VerifyLatePin {
			outcome.LateConstraintEvaluated = true
			rec, ok := inv.Get(pinMeta.BlockID)
			if ok && rec.Meta.Tier == TierL0 && !rec.Meta.Shortened {
				outcome.LateConstraintPassed = true
			} else {
				outcome.HardInvariants.LostPins++
			}
		}
		if ts.HiddenCheck {
			outcome.HiddenCheckEvaluated = true
			// Hidden check passes iff L0 pin is preserved and no unrecovered context loss occurred.
			rec, ok := inv.Get(pinMeta.BlockID)
			if !ok || rec.Meta.Tier != TierL0 {
				outcome.HiddenCheckFailed = true
				outcome.HardInvariants.LostPins++
			}
		}

		prevResidentTokens = projectedAfterTokens
		prevCacheWarm = true
	}

	if affinitySavedMs > 0 {
		outcome.EndToEndLatencyMs = max(100.0, outcome.EndToEndLatencyMs-affinitySavedMs)
	}

	// Deterministic acceptance outcome: pinned constraints intact + hidden check passes;
	// dissent/rework archetype incurs one repair cycle before eventual acceptance.
	outcome.UniqueFirstIncluded = amp.UniqueFirstIncluded
	outcome.PeakResidentTokens = amp.PeakResidentTokens
	regSum := regret.Summary(uint64(len(fx.Turns)), true)
	outcome.EligibleEvictions = regSum.TotalEvictions
	outcome.ObservableFollowUp = regSum.ObservableCloseCount
	outcome.CensoredEvictions = regSum.CensoredCloseCount
	outcome.Restore1 = regSum.Reuse1Count
	outcome.Restore4 = regSum.Reuse4Count
	outcome.Restore16 = regSum.Reuse16Count
	outcome.RestoreClose = regSum.ReuseCloseCount
	outcome.HarmlessRestores = regSum.HarmlessRetrievalCount
	outcome.MissingContextFailures = regSum.VerifiedMissingContextCount
	outcome.AdmissionMisses = regSum.AdmissionMissCount
	outcome.RepeatedChurn = regSum.RepeatedChurnCount

	accOut, accErr := TryF5ExpComputeRootAcceptance(
		outcome.HardInvariants.AllClean(), outcome.HiddenCheckFailed,
		outcome.LateConstraintEvaluated, outcome.LateConstraintPassed, outcome.WitnessDissent,
	)
	if accErr != nil {
		return RootRunOutcome{}, accErr
	}
	outcome.Gen1Accepted = accOut.Gen1Accepted
	outcome.EventualAccepted = accOut.EventualAccepted
	return outcome, nil
}

func demoteDormantGroups(
	inv *MemoryInventory,
	regret *RegretTracker,
	blockID string,
	turn uint64,
	candidateIDs []string,
	sourceKeyByBlock map[string]string,
) (*MemoryInventory, int64) {
	var removed int64
	for _, bid := range candidateIDs {
		rec, ok := inv.Get(bid)
		if !ok || rec.Meta.Tier == TierL0 || rec.Meta.Tier == TierL3 {
			continue
		}
		nextInv, err := inv.DemoteGroup([]string{bid}, TierL3, turn)
		if err != nil {
			continue
		}
		inv = nextInv
		removed += rec.Meta.TokenEstimate
		_ = regret.RecordEviction(EvictionEvent{
			EvictionID:    fmt.Sprintf("evict_%s_t%02d_%s", blockID, turn, bid),
			BlockID:       bid,
			SourceKey:     sourceKeyByBlock[bid],
			SourceVersion: rec.Meta.SourceVersion,
			EvictedTurn:   turn,
			EvictedTokens: rec.Meta.TokenEstimate,
			BaselineUsed:  BaselineDAG,
		})
	}
	return inv, removed
}

func armMaskBits(m ArmMask) int {
	return int(mustExpF5(TryF5ExpArmMaskBits(m.ModelTaper, m.ContextManage, m.Admission)))
}

func buildExperimentSnapshot(
	fx SyntheticRootFixture,
	scopeID, policyRev, model, vocabDigest string,
	mask ArmMask,
	turn uint64,
	activeTokens int64,
	now time.Time,
	trigger TriggerPoint,
) ContextSnapshot {
	return ContextSnapshot{
		SchemaVersion:        SchemaVersion,
		VocabularyVersion:    VocabularyVersion,
		VocabularyDigest:     vocabDigest,
		SnapshotID:           fmt.Sprintf("snap_%s_t%02d_%s", fx.BlockID, turn, trigger),
		TriggerPoint:         trigger,
		EventID:              fmt.Sprintf("ev_%s_t%02d_%s", fx.BlockID, turn, trigger),
		StreamSeq:            turn,
		SessionIncarnation:   "sess_" + fx.BlockID,
		ScopeID:              scopeID,
		TaskID:               "task_" + fx.BlockID,
		TaskGeneration:       1,
		LogicalTurn:          turn,
		ToolRound:            1,
		NodePhase:            "execute",
		PlanHead:             "plan_head_p7",
		AuthorityEpoch:       1,
		PolicyRevision:       policyRev,
		ModelRevision:        model,
		PriceRevision:        "price_synth_p7_v1",
		CapabilityRevision:   1,
		WorkingSetRevision:   turn,
		BudgetRevision:       1,
		Mode:                 ModeExperiment,
		Arm:                  mask,
		Metering:             fx.Metering,
		HostSurface:          fx.HostSurface,
		Role:                 "worker",
		ObservedCoveragePct:  100,
		ActiveBlockCount:     int(turn) + 1,
		ActiveTokensEstimate: activeTokens,
		HardWindowTokens:     fx.HardWindowTokens,
		ElasticTargetTokens:  fx.ElasticTargetTokens,
		ObservedAt:           now,
		TrustedSource:        true,
	}
}

func buildSyntheticAdmissionRequest(ts SyntheticTurnSpec, hdl *ScopeHandle, blkID, grpID string) AdmissionRequest {
	switch ts.ToolKind {
	case AdmissionKindFailedTest:
		return AdmissionRequest{
			Kind:   AdmissionKindFailedTest,
			Handle: hdl,
			FailedTest: &FailedTestInput{
				RawOutput:        strings.Repeat("PASS ok_case\n", 180) + "FAIL TestEdgeCase: expected 42 got 41\n",
				PassedCount:      180,
				FailedCount:      max(1, ts.FailureCount),
				TotalLines:       182,
				ExactTokens:      ts.RawTokens,
				TokenProvenance:  TokenProvExactProvider,
				RestoreAvailable: ts.Recoverable,
				BlockID:          blkID,
				ProtocolGroupID:  grpID,
				Failures: []TestFailure{
					{FailureID: "TestEdgeCase", Package: "pkg_core", Summary: "assertion mismatch", Excerpt: "expected 42 got 41", LineNumber: 181},
				},
			},
		}
	case AdmissionKindUnchangedRead:
		priorVer := uint64(0)
		if ts.RepeatedRead {
			priorVer = ts.SourceVersion
		}
		return AdmissionRequest{
			Kind:   AdmissionKindUnchangedRead,
			Handle: hdl,
			UnchangedRead: &UnchangedReadInput{
				RawOutput:                strings.Repeat("line_of_source_code_for_eval\n", 120),
				PriorBlockID:             "blk_prev_visible",
				PriorVersion:             priorVer,
				CurrentVersion:           ts.SourceVersion,
				StillVisibleInWorkingSet: ts.RepeatedRead,
				TotalLines:               120,
				ExactTokens:              ts.RawTokens,
				TokenProvenance:          TokenProvExactProvider,
				RestoreAvailable:         ts.Recoverable,
				BlockID:                  blkID,
				ProtocolGroupID:          grpID,
			},
		}
	case AdmissionKindBoardDelta:
		return AdmissionRequest{
			Kind:   AdmissionKindBoardDelta,
			Handle: hdl,
			BoardDelta: &BoardDeltaInput{
				RawOutput:        strings.Repeat("passive status heartbeat update\n", 100),
				PriorCursorSeq:   ts.Turn,
				ExactTokens:      ts.RawTokens,
				TokenProvenance:  TokenProvExactProvider,
				RestoreAvailable: ts.Recoverable,
				BlockID:          blkID,
				ProtocolGroupID:  grpID,
				Entries: []BoardDeltaEntry{
					{Seq: ts.Turn*10 + 1, EntryID: fmt.Sprintf("ent_%d_1", ts.Turn), Kind: "chat", Action: "post", Intent: "fyi", Silent: true, DedupeKey: "passive_status", RenderedText: strings.Repeat("passive status update ", 30)},
					{Seq: ts.Turn*10 + 2, EntryID: fmt.Sprintf("ent_%d_2", ts.Turn), Kind: "chat", Action: "post", Intent: "fyi", Silent: true, DedupeKey: "passive_status", RenderedText: strings.Repeat("passive status update ", 30)},
					{Seq: ts.Turn*10 + 3, EntryID: fmt.Sprintf("ent_%d_3", ts.Turn), Kind: "chat", Action: "post", Intent: "fyi", Silent: true, DedupeKey: "passive_status", RenderedText: strings.Repeat("passive status update ", 30)},
					{Seq: ts.Turn*10 + 4, EntryID: fmt.Sprintf("ent_%d_4", ts.Turn), Kind: "chat", Action: "post", Intent: "request_reply", MentionsMe: true, RenderedText: "check boundary invariant"},
				},
			},
		}
	default:
		return AdmissionRequest{
			Kind:   AdmissionKindBuildSuccess,
			Handle: hdl,
			BuildSuccess: &BuildSuccessInput{
				RawOutput:        strings.Repeat("compile unit ok\n", 220),
				Succeeded:        true,
				StatusLabel:      "ok",
				Warnings:         []string{"unused helper warning"},
				OutputRefs:       []string{"ref_build_artifact"},
				TotalLines:       220,
				ExactTokens:      ts.RawTokens,
				TokenProvenance:  TokenProvExactProvider,
				RestoreAvailable: ts.Recoverable,
				BlockID:          blkID,
				ProtocolGroupID:  grpID,
			},
		}
	}
}

// AggregateScorecard aggregates per-root outcomes into the complete §7.3 ScorecardMetrics.
func AggregateScorecard(outcomes []RootRunOutcome) ScorecardMetrics {
	if len(outcomes) == 0 {
		return ScorecardMetrics{}
	}
	fOut := make([]F5RootOutcomeIn, 0, len(outcomes))
	decLats := make([]float64, 0, len(outcomes)*10)
	projLats := make([]float64, 0, len(outcomes)*6)
	e2eAll := make([]float64, 0, len(outcomes))
	for _, o := range outcomes {
		fOut = append(fOut, F5RootOutcomeIn{
			Metering: fariUtf8(string(o.Metering), 32), Gen1Accepted: o.Gen1Accepted, EventualAccepted: o.EventualAccepted,
			WitnessDissent: o.WitnessDissent, HiddenCheckEvaluated: o.HiddenCheckEvaluated, HiddenCheckFailed: o.HiddenCheckFailed,
			LateConstraintEvaluated: o.LateConstraintEvaluated, LateConstraintPassed: o.LateConstraintPassed,
			ProcessedTokens: o.ProcessedTokens, EstimatedCostUsd: o.EstimatedCostUSD, CostKnown: o.CostKnown,
			CallQuotaUnits: o.CallQuotaUnits, VisibleInputTokens: o.VisibleInputTokens, UniqueFirstIncluded: o.UniqueFirstIncluded,
			UntrackedPrefixTokens: o.UntrackedPrefixTokens, PeakResidentTokens: o.PeakResidentTokens,
			EligibleOriginalTokens: o.EligibleOriginalTokens, FirstIncludedTokens: o.FirstIncludedTokens,
			ShortenedGroups: int64(o.ShortenedGroups), ExpansionRequests: int64(o.ExpansionRequests), LaterExplicitRefs: int64(o.LaterExplicitRefs),
			EligibleEvictions: int64(o.EligibleEvictions), ObservableFollowUp: int64(o.ObservableFollowUp), CensoredEvictions: int64(o.CensoredEvictions),
			Restore1: int64(o.Restore1), Restore4: int64(o.Restore4), Restore16: int64(o.Restore16), RestoreClose: int64(o.RestoreClose),
			HarmlessRestores: int64(o.HarmlessRestores), MissingContextFailures: int64(o.MissingContextFailures), AdmissionMisses: int64(o.AdmissionMisses),
			RestoreTokens: o.RestoreTokens, RestoreLatencyMs: o.RestoreLatencyMs, RepeatedChurn: int64(o.RepeatedChurn),
			KvRetentionKnown: o.KVRetentionKnown, AttributableCacheReads: o.AttributableCacheReads, ReusablePrefixTokens: o.ReusablePrefixTokens,
			GlobalPrefixTokens: o.GlobalPrefixTokens, EndToEndLatencyMs: o.EndToEndLatencyMs,
			CheckpointOverheadMs: o.CheckpointOverheadMs, RotationOverheadMs: o.RotationOverheadMs,
			CoverageGaps: int64(o.CoverageGaps), MissingTelemetry: int64(o.MissingTelemetry),
			ProposedActions: int64(o.ProposedActions), ConfirmedActions: int64(o.ConfirmedActions),
			NoOpDecisions: int64(o.NoOpDecisions), NonCompliantDecisions: int64(o.NonCompliantDecisions),
			HiPinViolations: int64(o.HardInvariants.LostPins), HiGroupSplits: int64(o.HardInvariants.UnauthorizedTransfers),
			HiAuthzViolations: int64(o.HardInvariants.MalformedToolGroups), HiPrivacyLeaks: int64(o.HardInvariants.DuplicateDestructiveActs),
			HiVerifierMutations: int64(o.HardInvariants.VerifierContamination), HiSilentDrops: int64(o.HardInvariants.ArmAdherenceViolations),
			HiAddedProviderCalls: int64(o.HardInvariants.AddedProviderPolicyCalls),
		})
		decLats = append(decLats, o.DecisionLatenciesUs...)
		projLats = append(projLats, o.ProjectionLatenciesUs...)
		e2eAll = append(e2eAll, o.EndToEndLatencyMs)
	}
	fDec, fProj := decLats, projLats
	if len(fDec) > 8192 {
		fDec = nil
	}
	if len(fProj) > 8192 {
		fProj = nil
	}
	var m F5ScorecardMetricsOut
	if len(fOut) <= 1024 {
		m, _ = TryF5AggregateScorecard(fOut, fDec, fProj)
	} else {
		chunks := make([]F5ScorecardMetricsOut, 0, (len(fOut)+1023)/1024)
		for off := 0; off < len(fOut); off += 1024 {
			c, _ := TryF5AggregateScorecard(fOut[off:min(len(fOut), off+1024)], nil, nil)
			chunks = append(chunks, c)
		}
		for len(chunks) > 256 {
			next := make([]F5ScorecardMetricsOut, 0, (len(chunks)+255)/256)
			for off := 0; off < len(chunks); off += 256 {
				mc, _ := TryF5MergeCeScorecards(chunks[off:min(len(chunks), off+256)])
				next = append(next, mc)
			}
			chunks = next
		}
		m, _ = TryF5MergeCeScorecards(chunks)
		m.RelE2eP50Ms, m.RelE2eP95Ms, m.RelE2eP99Ms = PercentileFloat64(e2eAll, 0.50), PercentileFloat64(e2eAll, 0.95), PercentileFloat64(e2eAll, 0.99)
		fDec, fProj = nil, nil
	}
	sc := ScorecardMetrics{
		AssignedRoots: int(m.AssignedRoots), Gen1AcceptedRoots: int(m.Gen1AcceptedRoots),
		EventualAcceptedRoots: int(m.EventualAcceptedRoots), WitnessDissentRoots: int(m.WitnessDissentRoots),
		HiddenCheckEvaluatedRoots: int(m.HiddenCheckEvaluatedRoots), HiddenCheckFailedRoots: int(m.HiddenCheckFailedRoots),
		LateConstraintEvaluated: int(m.LateConstraintEvaluated), LateConstraintPassed: int(m.LateConstraintPassed),
		Gen1AcceptanceRate: m.Gen1AcceptanceRate, EventualAcceptanceRate: m.EventualAcceptanceRate,
		WitnessDissentRate: m.WitnessDissentRate, HiddenCheckFailureRate: m.HiddenCheckFailureRate, LateConstraintPassRate: m.LateConstraintPassRate,
		TotalProcessedTokens: m.TotalProcessedTokens, ProcessedTokensPerAcc: m.ProcessedTokensPerAcc, ProcessedTokensDefined: m.ProcessedTokensDefined,
		EstimatedCostUSD: m.EstimatedCostUsd, MeteredCostPerAccUSD: m.MeteredCostPerAccUsd, MeteredCostDefined: m.MeteredCostDefined, MissingCostCount: int(m.MissingCostCount),
		TotalCallQuotaUnits: m.TotalCallQuotaUnits, CallQuotaUnitsPerAcc: m.CallQuotaUnitsPerAcc, CallQuotaDefined: m.CallQuotaDefined,
		UniqueFirstIncludedTokens: m.UniqueFirstIncludedTokens, ContextAmplification: m.ContextAmplification, AmplificationDefined: m.AmplificationDefined,
		UntrackedPrefixTokens: m.UntrackedPrefixTokens, PeakResidentTokens: m.PeakResidentTokens,
		Admission: AdmissionScorecard{
			EligibleOriginalTokens: m.AdmEligibleOriginalTokens, FirstIncludedTokens: m.AdmFirstIncludedTokens,
			ShortenedGroups: int(m.AdmShortenedGroups), ExpansionRequests: int(m.AdmExpansionRequests),
			LaterExplicitVersionRefs: int(m.AdmLaterExplicitRefs), DetectionCoverage: m.AdmDetectionCoverage,
		},
		EvictionRegret: EvictionRegretScorecard{
			EligibleEvictedGroups: int(m.RegEligibleEvictedGroups), ObservableFollowUp: int(m.RegObservableFollowUp),
			CensoredGroups: int(m.RegCensoredGroups), RestoreWithin1Turn: int(m.RegRestore1),
			RestoreWithin4Turns: int(m.RegRestore4), RestoreWithin16Turns: int(m.RegRestore16), RestoreByClose: int(m.RegRestoreClose),
			HarmlessRestores: int(m.RegHarmlessRestores), MissingContextFailures: int(m.RegMissingContextFailures),
			AdmissionMisses: int(m.RegAdmissionMisses), RestoreTokens: m.RegRestoreTokens, RestoreLatencyMs: m.RegRestoreLatencyMs, RepeatedChurnEvents: int(m.RegRepeatedChurn),
		},
		KVRetention: KVRetentionScorecard{
			KVRetentionKnown: m.KvRetentionKnown, AttributableCacheReadTokens: m.KvAttributableCacheReads,
			ReusablePrefixTokens: m.KvReusablePrefixTokens, ObservedReuseRatio: m.KvObservedReuseRatio, GlobalSystemToolsPrefixTokens: m.KvGlobalPrefixTokens,
		},
		Reliability: ReliabilityLatencyScorecard{
			EndToEndP50Ms: m.RelE2eP50Ms, EndToEndP95Ms: m.RelE2eP95Ms, EndToEndP99Ms: m.RelE2eP99Ms,
			DecisionWarmP50Us: m.RelDecWarmP50Us, DecisionWarmP95Us: m.RelDecWarmP95Us, DecisionWarmP99Us: m.RelDecWarmP99Us,
			ProjectionLatencyP95Us: m.RelProjP95Us, CheckpointOverheadMs: m.RelCheckpointOverheadMs, RotationOverheadMs: m.RelRotationOverheadMs,
			CoverageGaps: int(m.RelCoverageGaps), MissingDataCount: int(m.RelMissingDataCount),
			ActionConfirmRate: m.RelActionConfirmRate, NoOpRate: m.RelNoOpRate, NonComplianceRate: m.RelNonComplianceRate,
		},
		HardInvariants: HardInvariantCounters{
			LostPins: int(m.HiPinViolations), UnauthorizedTransfers: int(m.HiGroupSplits), MalformedToolGroups: int(m.HiAuthzViolations),
			DuplicateDestructiveActs: int(m.HiPrivacyLeaks), VerifierContamination: int(m.HiVerifierMutations), ArmAdherenceViolations: int(m.HiSilentDrops),
			AddedProviderPolicyCalls: int(m.HiAddedProviderCalls),
		},
	}
	if fDec == nil && len(decLats) > 0 {
		sc.Reliability.DecisionWarmP50Us = PercentileFloat64(decLats, 0.50)
		sc.Reliability.DecisionWarmP95Us = PercentileFloat64(decLats, 0.95)
		sc.Reliability.DecisionWarmP99Us = PercentileFloat64(decLats, 0.99)
	}
	if fProj == nil && len(projLats) > 0 {
		sc.Reliability.ProjectionLatencyP95Us = PercentileFloat64(projLats, 0.95)
	}
	return sc
}

// ComputeFactorialEffects computes all 7 balanced 2x2x2 factorial contrasts
// (main M, C, A; 2-way MC, MA, CA; 3-way MCA) with block-bootstrap 95% CIs.
func ComputeFactorialEffects(blocks []MatchedBlockOutcomes, resamples int, seed uint64) FactorialEffectsReport {
	if resamples <= 0 {
		resamples = 400
	}
	rep := FactorialEffectsReport{MatchedBlocks: len(blocks), BootstrapResamples: resamples}
	if len(blocks) == 0 {
		return rep
	}
	arms := [8]ArmID{ArmA, ArmB, ArmC, ArmD, ArmE, ArmF, ArmG, ArmH}
	in := make([]FactorialArmBlockIn, len(blocks))
	for i, mb := range blocks {
		o := [8]RootRunOutcome{
			mb.ByArm[arms[0]], mb.ByArm[arms[1]], mb.ByArm[arms[2]], mb.ByArm[arms[3]],
			mb.ByArm[arms[4]], mb.ByArm[arms[5]], mb.ByArm[arms[6]], mb.ByArm[arms[7]],
		}
		in[i] = FactorialArmBlockIn{
			Tok0: o[0].ProcessedTokens, Tok1: o[1].ProcessedTokens, Tok2: o[2].ProcessedTokens, Tok3: o[3].ProcessedTokens,
			Tok4: o[4].ProcessedTokens, Tok5: o[5].ProcessedTokens, Tok6: o[6].ProcessedTokens, Tok7: o[7].ProcessedTokens,
			Cost0: o[0].EstimatedCostUSD, Cost1: o[1].EstimatedCostUSD, Cost2: o[2].EstimatedCostUSD, Cost3: o[3].EstimatedCostUSD,
			Cost4: o[4].EstimatedCostUSD, Cost5: o[5].EstimatedCostUSD, Cost6: o[6].EstimatedCostUSD, Cost7: o[7].EstimatedCostUSD,
			Acc0: o[0].EventualAccepted, Acc1: o[1].EventualAccepted, Acc2: o[2].EventualAccepted, Acc3: o[3].EventualAccepted,
			Acc4: o[4].EventualAccepted, Acc5: o[5].EventualAccepted, Acc6: o[6].EventualAccepted, Acc7: o[7].EventualAccepted,
		}
	}
	if len(in) <= 1024 && resamples <= 8192 {
		if out, err := TryF5ExpComputeFactorialEffects(in, int64(resamples), seed); err == nil && out.Ok {
			var tm, cm, am [8]float64
			copy(tm[:], out.PointTokMeans)
			copy(cm[:], out.PointCostMeans)
			copy(am[:], out.PointAccMeans)
			tokPt, costPt, accPt := eval2x2x2Contrasts(tm), eval2x2x2Contrasts(cm), eval2x2x2Contrasts(am)
			for k := 0; k < len(out.TokEffects) && k < 7; k++ {
				rep.TokenPerAccEffects = append(rep.TokenPerAccEffects, FactorialEffect{Name: out.TokEffects[k].Name, Estimate: tokPt[k], CILow: out.TokEffects[k].CiLow, CIHigh: out.TokEffects[k].CiHigh})
				rep.CostPerAccEffects = append(rep.CostPerAccEffects, FactorialEffect{Name: out.CostEffects[k].Name, Estimate: costPt[k], CILow: out.CostEffects[k].CiLow, CIHigh: out.CostEffects[k].CiHigh})
				rep.AcceptanceEffects = append(rep.AcceptanceEffects, FactorialEffect{Name: out.AccEffects[k].Name, Estimate: accPt[k], CILow: out.AccEffects[k].CiLow, CIHigh: out.AccEffects[k].CiHigh})
			}
			return rep
		}
	}

	calcSample := func(sample []FactorialArmBlockIn) ([7]float64, [7]float64, [7]float64) {
		var tm, cm, am [8]float64
		var sumTok [8]int64
		var sumCost [8]float64
		var sumAcc [8]int64
		for _, blk := range sample {
			toks := [8]int64{blk.Tok0, blk.Tok1, blk.Tok2, blk.Tok3, blk.Tok4, blk.Tok5, blk.Tok6, blk.Tok7}
			costs := [8]float64{blk.Cost0, blk.Cost1, blk.Cost2, blk.Cost3, blk.Cost4, blk.Cost5, blk.Cost6, blk.Cost7}
			accs := [8]bool{blk.Acc0, blk.Acc1, blk.Acc2, blk.Acc3, blk.Acc4, blk.Acc5, blk.Acc6, blk.Acc7}
			for j := 0; j < 8; j++ {
				sumTok[j] += toks[j]
				sumCost[j] += costs[j]
				if accs[j] {
					sumAcc[j]++
				}
			}
		}
		nf := float64(len(sample))
		for j := 0; j < 8; j++ {
			am[j] = float64(sumAcc[j]) / nf
			if sumAcc[j] > 0 {
				tm[j] = float64(sumTok[j]) / float64(sumAcc[j])
				cm[j] = sumCost[j] / float64(sumAcc[j])
			}
		}
		return eval2x2x2Contrasts(tm), eval2x2x2Contrasts(cm), eval2x2x2Contrasts(am)
	}
	contrastNames := []string{"M", "C", "A", "MC", "MA", "CA", "MCA"}
	tokPt, costPt, accPt := calcSample(in)
	var tokBoot, costBoot, accBoot [7][]float64
	for k := 0; k < 7; k++ {
		tokBoot[k] = make([]float64, resamples)
		costBoot[k] = make([]float64, resamples)
		accBoot[k] = make([]float64, resamples)
	}
	st := seed ^ 0x9e3779b97f4a7c15
	sample := make([]FactorialArmBlockIn, len(in))
	for r := 0; r < resamples; r++ {
		for i := range sample {
			step, sErr := TryF5ExpRngStepBound(st, int64(len(in)))
			if sErr == nil {
				st = step.NextState
				sample[i] = in[step.Val]
			} else {
				sample[i] = in[i]
			}
		}
		tb, cb, ab := calcSample(sample)
		for k := 0; k < 7; k++ {
			tokBoot[k][r], costBoot[k][r], accBoot[k][r] = tb[k], cb[k], ab[k]
		}
	}
	for k := 0; k < 7; k++ {
		rep.TokenPerAccEffects = append(rep.TokenPerAccEffects, FactorialEffect{
			Name: contrastNames[k], Estimate: tokPt[k],
			CILow: PercentileFloat64(tokBoot[k], 0.025), CIHigh: PercentileFloat64(tokBoot[k], 0.975),
		})
		rep.CostPerAccEffects = append(rep.CostPerAccEffects, FactorialEffect{
			Name: contrastNames[k], Estimate: costPt[k],
			CILow: PercentileFloat64(costBoot[k], 0.025), CIHigh: PercentileFloat64(costBoot[k], 0.975),
		})
		rep.AcceptanceEffects = append(rep.AcceptanceEffects, FactorialEffect{
			Name: contrastNames[k], Estimate: accPt[k],
			CILow: PercentileFloat64(accBoot[k], 0.025), CIHigh: PercentileFloat64(accBoot[k], 0.975),
		})
	}
	return rep
}

// eval2x2x2Contrasts computes exact orthogonal contrasts over cell means [A,B,C,D,E,F,G,H].
// Order: M, C, A, MC, MA, CA, MCA.
func eval2x2x2Contrasts(y [8]float64) [7]float64 {
	c, err := TryF5Eval2x2x2Contrasts(y[0], y[1], y[2], y[3], y[4], y[5], y[6], y[7])
	if err != nil {
		return [7]float64{}
	}
	return [7]float64{c.C0, c.C1, c.C2, c.C3, c.C4, c.C5, c.C6}
}

// ApplyMultiplicityCorrection computes the adjusted one-sided alpha for familySize
// cohort comparisons using Bonferroni or Holm-Bonferroni step-down.
// For Holm, rank must be the 0-indexed ascending p-value rank capped at the first
// non-rejection step; passing rank < 0 falls back conservatively to Bonferroni (alpha/m).
func ApplyMultiplicityCorrection(alpha float64, method MultiplicityMethod, familySize, rank int) float64 {
	v, err := TryF5ApplyMultiplicityCorrection(alpha, fariUtf8(string(method), 32), int64(familySize), int64(rank))
	if err != nil {
		return 0.05
	}
	return v
}

// HolmBoundAlphas computes FWER-controlled per-cohort one-sided bound alphas
// strictly invariant to cohort ordering. For Bonferroni, every cohort uses alpha/m.
// For Holm, cohorts are sorted by ascending p-value and step-down stops at the
// first non-rejection: rejected cohorts at step k use alpha/(m-k), while all
// non-rejected cohorts use alpha/(m-R) where R is the count of rejected cohorts
// (so when R==0, every cohort uses conservative alpha/m, never unadjusted alpha).
func HolmBoundAlphas(pValues []float64, alpha float64, method MultiplicityMethod) ([]float64, []HolmResult) {
	if len(pValues) == 0 {
		return nil, nil
	}
	if len(pValues) <= 256 {
		o, err := TryF5HolmBoundAlphas(pValues, alpha, fariUtf8(string(method), 32))
		if err == nil {
			res := make([]HolmResult, len(o.Results))
			for i, r := range o.Results {
				res[i] = HolmResult{Index: int(r.Index), RawPValue: r.RawPValue, AdjustedPValue: r.AdjustedPValue, ThresholdAlpha: r.ThresholdAlpha, Rejected: r.Rejected}
			}
			return o.Alphas, res
		}
	}
	if alpha <= 0 {
		alpha = 0.05
	}
	holm := ApplyHolmBonferroni(pValues, alpha)
	alphas := make([]float64, len(pValues))
	for i := range alphas {
		if method == MultiplicityNone || method == "" {
			alphas[i] = alpha
		} else {
			alphas[i] = alpha / float64(len(pValues))
		}
	}
	return alphas, holm
}

func fnv64a(s string) uint64 {
	raw := []byte(s)
	if len(raw) == 0 {
		h, _ := TryF5ExpFnv64aBytes(nil)
		return h
	}
	h := uint64(14695981039346656037)
	for off := 0; off < len(raw); off += 4096 {
		end := min(len(raw), off+4096)
		nh, err := TryF5ExpFnv64aBytesFrom(h, raw[off:end])
		if err != nil {
			for _, b := range raw[off:end] {
				h = (h ^ uint64(b)) * 1099511628211
			}
		} else {
			h = nh
		}
	}
	return h
}

// HolmResult records one hypothesis's step-down Holm-Bonferroni adjustment.
type HolmResult struct {
	Index          int     `json:"index"`
	RawPValue      float64 `json:"raw_p_value"`
	AdjustedPValue float64 `json:"adjusted_p_value"`
	ThresholdAlpha float64 `json:"threshold_alpha"`
	Rejected       bool    `json:"rejected"`
}

// ApplyHolmBonferroni performs exact Holm-Bonferroni step-down multiplicity adjustment.
func ApplyHolmBonferroni(pValues []float64, alpha float64) []HolmResult {
	m := len(pValues)
	if m == 0 {
		return nil
	}
	if m <= 256 {
		if raw, err := TryF5ApplyHolmBonferroni(pValues, alpha); err == nil {
			out := make([]HolmResult, len(raw))
			for i, r := range raw {
				out[i] = HolmResult{Index: int(r.Index), RawPValue: r.RawPValue, AdjustedPValue: r.AdjustedPValue, ThresholdAlpha: r.ThresholdAlpha, Rejected: r.Rejected}
			}
			return out
		}
	}
	if alpha <= 0 {
		alpha = 0.05
	}
	order := make([]int, m)
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool { return pValues[order[i]] < pValues[order[j]] })
	out, runningMax, stillRejecting := make([]HolmResult, m), 0.0, true
	for k, origIdx := range order {
		p, denom := pValues[origIdx], float64(m-k)
		adj := max(runningMax, min(1.0, p*denom))
		runningMax = adj
		thresh := alpha / denom
		if p > thresh {
			stillRejecting = false
		}
		out[origIdx] = HolmResult{Index: origIdx, RawPValue: p, AdjustedPValue: adj, ThresholdAlpha: thresh, Rejected: stillRejecting}
	}
	return out
}

// ComputePairedContrast performs cluster-aware paired root/block bootstrap resampling
// for token ratios, cost/call-unit ratios, acceptance diffs, and p95 latency ratios.
func ComputePairedContrast(blocks []MatchedBlockOutcomes, treatment, ref ArmID, cfg ContrastConfig) ContrastResult {
	if cfg.Resamples <= 0 {
		cfg.Resamples = 400
	}
	if cfg.Alpha <= 0 || cfg.Alpha >= 0.5 {
		cfg.Alpha = 0.05
	}
	if cfg.FamilySize <= 0 {
		cfg.FamilySize = 1
	}
	adjAlpha := cfg.ExplicitAlpha
	if adjAlpha <= 0 || adjAlpha >= 0.5 {
		adjAlpha = ApplyMultiplicityCorrection(cfg.Alpha, cfg.Multiplicity, cfg.FamilySize, cfg.FamilyRank)
	}
	callTarget := cfg.CallUnitTargetReduction
	if callTarget <= 0 {
		callTarget = DefaultPromotionCostReductionGate
	}
	res := ContrastResult{
		Label: cfg.Label, TreatmentArm: treatment, ReferenceArm: ref, Primary: cfg.Primary, Exploratory: cfg.Exploratory,
		MatchedBlocks: len(blocks), BootstrapResamples: cfg.Resamples, Alpha: cfg.Alpha, AdjustedAlpha: adjAlpha,
		MultiplicityMethod: cfg.Multiplicity, MultiplicityFamilySize: cfg.FamilySize,
	}
	if len(blocks) == 0 {
		return res
	}
	clustersMap := make(map[string][]MatchedBlockOutcomes)
	var clusterKeys []string
	for _, b := range blocks {
		cid := b.ClusterID
		if cid == "" {
			cid = b.BlockID
		}
		if _, ok := clustersMap[cid]; !ok {
			clusterKeys = append(clusterKeys, cid)
		}
		clustersMap[cid] = append(clustersMap[cid], b)
	}
	slices.Sort(clusterKeys)
	flat := make([]PairedBlockIn, 0, len(blocks))
	ranges := make([]ClusterRangeIn, 0, len(clusterKeys))
	for cIdx, ck := range clusterKeys {
		grp := clustersMap[ck]
		ranges = append(ranges, ClusterRangeIn{StartIdx: int64(len(flat)), Length: int64(len(grp))})
		for _, mb := range grp {
			to, ro := mb.ByArm[treatment], mb.ByArm[ref]
			flat = append(flat, PairedBlockIn{
				ClusterIdx: int64(cIdx), TTokens: to.ProcessedTokens, RTokens: ro.ProcessedTokens,
				TCalls: to.CallQuotaUnits, RCalls: ro.CallQuotaUnits, TCost: to.EstimatedCostUSD, RCost: ro.EstimatedCostUSD,
				TCostKnown: to.CostKnown, RCostKnown: ro.CostKnown, TGen1: to.Gen1Accepted, RGen1: ro.Gen1Accepted,
				TEv: to.EventualAccepted, REv: ro.EventualAccepted, TLateEval: to.LateConstraintEvaluated, RLateEval: ro.LateConstraintEvaluated,
				TLatePass: to.LateConstraintPassed, RLatePass: ro.LateConstraintPassed, THidEval: to.HiddenCheckEvaluated, RHidEval: ro.HiddenCheckEvaluated,
				THidFail: to.HiddenCheckFailed, RHidFail: ro.HiddenCheckFailed, TLatMs: to.EndToEndLatencyMs, RLatMs: ro.EndToEndLatencyMs,
			})
		}
	}
	meteringIn := fariUtf8(strings.ToValidUTF8(string(blocks[0].Metering), ""), 32)
	maxClusterLen := 0
	for _, r := range ranges {
		if int(r.Length) > maxClusterLen {
			maxClusterLen = int(r.Length)
		}
	}
	useClusters := len(ranges) >= 3
	maxDrawLat := len(flat)
	if useClusters {
		maxDrawLat = len(ranges) * maxClusterLen
	}
	if len(flat) <= 1024 && len(ranges) <= 1024 && cfg.Resamples <= 8192 && maxDrawLat <= 8192 {
		if out, err := TryF5ExpComputePairedContrast(flat, ranges, PairedContrastCfgIn{
			Resamples: int64(cfg.Resamples), AdjAlpha: adjAlpha, CallTarget: callTarget,
			Metering: meteringIn, Seed: cfg.Seed,
		}); err == nil && out.Ok {
			res.TokenRatioDefined, res.TokenRatioPoint, res.TokenReductionPoint = out.TokDef, out.TokRatioPt, out.TokRedPt
			res.TokenReductionOneSidedLower, res.TokenReductionOneSidedUpper = out.TokRedLo, out.TokRedHi
			res.TokenReductionCI = [2]float64{out.TokRedCiLo, out.TokRedCiHi}
			res.CostRatioDefined, res.CostRatioPoint, res.CostReductionPoint = out.CostDef, out.CostRatioPt, out.CostRedPt
			res.CostReductionOneSidedLower, res.CostReductionOneSidedUpper = out.CostRedLo, out.CostRedHi
			res.CostReductionCI = [2]float64{out.CostRedCiLo, out.CostRedCiHi}
			res.CallUnitRatioDefined, res.CallUnitReductionPoint, res.CallUnitReductionOneSidedLower = out.CallDef, out.CallRedPt, out.CallRedLo
			res.Gen1AccDiffPoint, res.Gen1AccDiffOneSidedLower, res.Gen1AccDiffOneSidedUpper = out.Gen1DiffPt, out.Gen1DiffLo, out.Gen1DiffHi
			res.Gen1AccDiffCI = [2]float64{out.Gen1DiffCiLo, out.Gen1DiffCiHi}
			res.EventualAccDiffPoint, res.EventualAccDiffOneSidedLower, res.EventualAccDiffOneSidedUpper = out.EvDiffPt, out.EvDiffLo, out.EvDiffHi
			res.EventualAccDiffCI = [2]float64{out.EvDiffCiLo, out.EvDiffCiHi}
			res.LatencyP95RatioPoint, res.LatencyP95RatioOneSidedLower, res.LatencyP95RatioOneSidedUpper = out.LatP95Pt, out.LatP95Lo, out.LatP95Hi
			res.LatencyP95RatioCI = [2]float64{out.LatP95CiLo, out.LatP95CiHi}
			res.LateConstraintDiffPoint, res.HiddenCheckDiffPoint, res.BootstrapGatePValue = out.LateDiffPt, out.HiddenDiffPt, out.BootGatePValue
			return res
		}
	}

	evalSample := func(sample []PairedBlockIn) (tokDef, costDef, callDef bool, tokRatio, tokRed, costRatio, costRed, callRed, g1Diff, evDiff, latRatio, lateDiff, hidDiff float64) {
		var tt, rt, tc, rc, tcm, rcm, tg1, rg1, tev, rev, tle, rle, tlp, rlp, the, rhe, thf, rhf int64
		var tco, rco float64
		tl := make([]float64, len(sample))
		rl := make([]float64, len(sample))
		for i, b := range sample {
			tt += b.TTokens
			rt += b.RTokens
			tc += b.TCalls
			rc += b.RCalls
			if b.TCostKnown {
				tco += b.TCost
			} else {
				tcm++
			}
			if b.RCostKnown {
				rco += b.RCost
			} else {
				rcm++
			}
			if b.TGen1 {
				tg1++
			}
			if b.RGen1 {
				rg1++
			}
			if b.TEv {
				tev++
			}
			if b.REv {
				rev++
			}
			if b.TLateEval {
				tle++
				if b.TLatePass {
					tlp++
				}
			}
			if b.RLateEval {
				rle++
				if b.RLatePass {
					rlp++
				}
			}
			if b.THidEval {
				the++
				if b.THidFail {
					thf++
				}
			}
			if b.RHidEval {
				rhe++
				if b.RHidFail {
					rhf++
				}
			}
			tl[i], rl[i] = b.TLatMs, b.RLatMs
		}
		nf := float64(max(1, len(sample)))
		g1Diff = float64(tg1-rg1) / nf
		evDiff = float64(tev-rev) / nf
		tokDef = tev > 0 && rev > 0 && rt > 0
		if tokDef {
			tokRatio = (float64(tt) / float64(tev)) / (float64(rt) / float64(rev))
			tokRed = 1.0 - tokRatio
		}
		costDef = tokDef && tcm == 0 && rcm == 0 && rco > 0
		if costDef {
			costRatio = (tco / float64(tev)) / (rco / float64(rev))
			costRed = 1.0 - costRatio
		}
		callDef = tokDef && meteringIn == string(MeteringCall) && rc > 0
		if callDef {
			callRed = 1.0 - ((float64(tc) / float64(tev)) / (float64(rc) / float64(rev)))
		}
		tp95, rp95 := PercentileFloat64(tl, 0.95), PercentileFloat64(rl, 0.95)
		latRatio = 1.0
		if rp95 > 0 {
			latRatio = tp95 / rp95
		}
		if tle > 0 && rle > 0 {
			lateDiff = float64(tlp)/float64(tle) - float64(rlp)/float64(rle)
		}
		if the > 0 && rhe > 0 {
			hidDiff = float64(thf)/float64(the) - float64(rhf)/float64(rhe)
		}
		return
	}
	tDef, cDef, clDef, tRat, tRed, cRat, cRed, clRed, g1Pt, evPt, latPt, latePt, hidPt := evalSample(flat)
	res.TokenRatioDefined, res.TokenRatioPoint, res.TokenReductionPoint = tDef, tRat, tRed
	res.CostRatioDefined, res.CostRatioPoint, res.CostReductionPoint = cDef, cRat, cRed
	res.CallUnitRatioDefined, res.CallUnitReductionPoint = clDef, clRed
	res.Gen1AccDiffPoint, res.EventualAccDiffPoint, res.LatencyP95RatioPoint = g1Pt, evPt, latPt
	res.LateConstraintDiffPoint, res.HiddenCheckDiffPoint = latePt, hidPt

	var trBoot, crBoot, clrBoot, g1Boot, evBoot, latBoot []float64
	st := (cfg.Seed ^ 2779096485) + 1013904242
	sample := make([]PairedBlockIn, 0, len(flat))
	for r := 0; r < cfg.Resamples; r++ {
		sample = sample[:0]
		if useClusters {
			for range ranges {
				step, sErr := TryF5ExpRngStepBound(st, int64(len(ranges)))
				idx := 0
				if sErr == nil {
					st = step.NextState
					idx = int(step.Val)
				}
				cr := ranges[idx]
				sample = append(sample, flat[cr.StartIdx:cr.StartIdx+cr.Length]...)
			}
		} else {
			for range flat {
				step, sErr := TryF5ExpRngStepBound(st, int64(len(flat)))
				idx := 0
				if sErr == nil {
					st = step.NextState
					idx = int(step.Val)
				}
				sample = append(sample, flat[idx])
			}
		}
		stDef, scDef, sclDef, _, sTR, _, sCR, sClR, sG1, sEv, sLat, _, _ := evalSample(sample)
		if stDef {
			trBoot = append(trBoot, sTR)
		}
		if scDef {
			crBoot = append(crBoot, sCR)
		}
		if sclDef {
			clrBoot = append(clrBoot, sClR)
		}
		g1Boot = append(g1Boot, sG1)
		evBoot = append(evBoot, sEv)
		latBoot = append(latBoot, sLat)
	}
	res.TokenReductionOneSidedLower, res.TokenReductionOneSidedUpper = PercentileFloat64(trBoot, adjAlpha), PercentileFloat64(trBoot, 1.0-adjAlpha)
	res.TokenReductionCI = [2]float64{PercentileFloat64(trBoot, adjAlpha/2), PercentileFloat64(trBoot, 1.0-adjAlpha/2)}
	res.CostReductionOneSidedLower, res.CostReductionOneSidedUpper = PercentileFloat64(crBoot, adjAlpha), PercentileFloat64(crBoot, 1.0-adjAlpha)
	res.CostReductionCI = [2]float64{PercentileFloat64(crBoot, adjAlpha/2), PercentileFloat64(crBoot, 1.0-adjAlpha/2)}
	res.CallUnitReductionOneSidedLower = PercentileFloat64(clrBoot, adjAlpha)
	res.Gen1AccDiffOneSidedLower, res.Gen1AccDiffOneSidedUpper = PercentileFloat64(g1Boot, adjAlpha), PercentileFloat64(g1Boot, 1.0-adjAlpha)
	res.Gen1AccDiffCI = [2]float64{PercentileFloat64(g1Boot, adjAlpha/2), PercentileFloat64(g1Boot, 1.0-adjAlpha/2)}
	res.EventualAccDiffOneSidedLower, res.EventualAccDiffOneSidedUpper = PercentileFloat64(evBoot, adjAlpha), PercentileFloat64(evBoot, 1.0-adjAlpha)
	res.EventualAccDiffCI = [2]float64{PercentileFloat64(evBoot, adjAlpha/2), PercentileFloat64(evBoot, 1.0-adjAlpha/2)}
	res.LatencyP95RatioOneSidedLower, res.LatencyP95RatioOneSidedUpper = PercentileFloat64(latBoot, adjAlpha), PercentileFloat64(latBoot, 1.0-adjAlpha)
	res.LatencyP95RatioCI = [2]float64{PercentileFloat64(latBoot, adjAlpha/2), PercentileFloat64(latBoot, 1.0-adjAlpha/2)}
	bootP := func(vals []float64, thresh float64) float64 {
		if len(vals) == 0 {
			return 1.0
		}
		hits := 0
		for _, v := range vals {
			if v < thresh {
				hits++
			}
		}
		return float64(hits+1) / float64(len(vals)+1)
	}
	res.BootstrapGatePValue = max(max(bootP(trBoot, DefaultPromotionTokenReductionGate), bootP(evBoot, DefaultPromotionAcceptanceMargin)), func() float64 {
		if meteringIn == string(MeteringCall) {
			return bootP(clrBoot, callTarget)
		}
		return bootP(crBoot, DefaultPromotionCostReductionGate)
	}())
	return res
}

// AllPromotionGatesCleared reports whether every §7.3 hard invariant and statistical gate passed.
func (d CohortVerdictDecision) AllPromotionGatesCleared() bool {
	return d.HardInvariantsOK &&
		d.ResidentLatencyCleared &&
		d.TokenGateCleared &&
		d.CostOrCallGateCleared &&
		d.Gen1AccGateCleared &&
		d.EventualAccGateCleared &&
		d.LatencyP95GateCleared
}

// EvaluateCohortVerdict applies the §7.3 promotion gates and returns one of
// promote, retain_deterministic, reject, or insufficient_evidence.
func EvaluateCohortVerdict(in CohortVerdictInput) CohortVerdictDecision {
	c := in.PrimaryContrast
	o, err := TryF5EvaluateCohortVerdict(F5CohortVerdictIn{
		CohortId: fariUtf8(in.CohortID, 128), Metering: fariUtf8(string(in.Metering), 32),
		SyntheticQualification: in.SyntheticQualification, MinRootsPerCohort: int64(in.MinRootsPerCohort),
		CallUnitTargetReduction:      in.CallUnitTargetReduction,
		TreatmentHardInvariantsClean: in.TreatmentScorecard.HardInvariants.AllClean(),
		TreatmentDecWarmP95Us:        in.TreatmentScorecard.Reliability.DecisionWarmP95Us,
		TreatmentAddedProviderCalls:  int64(in.TreatmentScorecard.HardInvariants.AddedProviderPolicyCalls),
		TreatmentEventualAccepted:    int64(in.TreatmentScorecard.EventualAcceptedRoots),
		ReferenceEventualAccepted:    int64(in.ReferenceScorecard.EventualAcceptedRoots),
		MatchedBlocks:                int64(c.MatchedBlocks), TokenRatioDefined: c.TokenRatioDefined,
		TokenRedLower: c.TokenReductionOneSidedLower, TokenRedUpper: c.TokenReductionOneSidedUpper,
		CostRatioDefined: c.CostRatioDefined, CostRedLower: c.CostReductionOneSidedLower, CostRedUpper: c.CostReductionOneSidedUpper,
		CallRatioDefined: c.CallUnitRatioDefined, CallRedLower: c.CallUnitReductionOneSidedLower,
		Gen1AccLower: c.Gen1AccDiffOneSidedLower, Gen1AccUpper: c.Gen1AccDiffOneSidedUpper,
		EvAccLower: c.EventualAccDiffOneSidedLower, EvAccUpper: c.EventualAccDiffOneSidedUpper,
		LateConstraintDiff: c.LateConstraintDiffPoint, HiddenCheckDiff: c.HiddenCheckDiffPoint,
		LatP95Lower: c.LatencyP95RatioOneSidedLower, LatP95Upper: c.LatencyP95RatioOneSidedUpper,
		LearnedCompared: in.LearnedCompared, LearnedBeatsDet: in.LearnedBeatsDet, DeterministicClearsAll: in.DeterministicClearsAll,
	})
	if err != nil {
		return CohortVerdictDecision{CohortID: in.CohortID, Metering: in.Metering, Verdict: VerdictReject, Reasons: []string{"fari_eval_error"}}
	}
	return CohortVerdictDecision{
		CohortID: in.CohortID, Metering: in.Metering, SyntheticQualification: in.SyntheticQualification,
		Verdict: CohortVerdict(o.Verdict), HardInvariantsOK: o.HardInvariantsOk,
		ResidentLatencyCleared: o.ResidentLatencyCleared, TokenGateCleared: o.TokenGateCleared,
		CostOrCallGateCleared: o.CostOrCallGateCleared, Gen1AccGateCleared: o.Gen1AccGateCleared,
		EventualAccGateCleared: o.EventualAccGateCleared, LatencyP95GateCleared: o.LatencyP95GateCleared,
		Reasons: o.Reasons,
	}
}

// PowerAnalysisConfig parameterizes §7.2 item 5 simulation-based sample-size estimation.
type PowerAnalysisConfig struct {
	BaselineAcceptance     float64            `json:"baseline_acceptance"`
	PairedDiscordanceRate  float64            `json:"paired_discordance_rate"`
	AcceptanceMargin       float64            `json:"acceptance_margin"`
	ExpectedAcceptanceDiff float64            `json:"expected_acceptance_diff"`
	BaselineTokensPerAcc   float64            `json:"baseline_tokens_per_acceptance"`
	TargetTokenReduction   float64            `json:"target_token_reduction"`
	ExpectedTokenReduction float64            `json:"expected_token_reduction"`
	TargetCostReduction    float64            `json:"target_cost_reduction"`
	ExpectedCostReduction  float64            `json:"expected_cost_reduction"`
	CostCV                 float64            `json:"cost_cv"`
	ClusterICC             float64            `json:"cluster_icc"`
	ClusterSize            int                `json:"cluster_size"`
	MissingnessRate        float64            `json:"missingness_rate"`
	Alpha                  float64            `json:"alpha"`
	Multiplicity           MultiplicityMethod `json:"multiplicity_method"`
	NumCohorts             int                `json:"num_cohorts"`
	TargetPower            float64            `json:"target_power"`
	Simulations            int                `json:"simulations"`
	AvgCallsPerRoot        float64            `json:"avg_calls_per_root"`
	AvgCostUSDPerRoot      float64            `json:"avg_cost_usd_per_root"`
	AvgWallSecondsPerRoot  float64            `json:"avg_wall_seconds_per_root"`
	Seed                   uint64             `json:"seed"`
}

// DefaultPowerAnalysisConfig returns realistic §7.2 preregistration defaults (>=90% power).
func DefaultPowerAnalysisConfig() PowerAnalysisConfig {
	return PowerAnalysisConfig{
		BaselineAcceptance:     0.90,
		PairedDiscordanceRate:  0.04,
		AcceptanceMargin:       DefaultPromotionAcceptanceMargin,
		ExpectedAcceptanceDiff: 0.0,
		BaselineTokensPerAcc:   220000,
		TargetTokenReduction:   DefaultPromotionTokenReductionGate,
		ExpectedTokenReduction: 0.36,
		TargetCostReduction:    DefaultPromotionCostReductionGate,
		ExpectedCostReduction:  0.22,
		CostCV:                 0.35,
		ClusterICC:             0.05,
		ClusterSize:            4,
		MissingnessRate:        0.05,
		Alpha:                  0.05,
		Multiplicity:           MultiplicityBonferroni,
		NumCohorts:             2,
		TargetPower:            0.90,
		Simulations:            800,
		AvgCallsPerRoot:        12,
		AvgCostUSDPerRoot:      0.45,
		AvgWallSecondsPerRoot:  45,
		Seed:                   20261220,
	}
}

// PowerAnalysisResult reports the simulated sample size, per-gate power, and budget forecast.
type PowerAnalysisResult struct {
	SchemaVersion        string              `json:"schema_version"`
	Config               PowerAnalysisConfig `json:"config"`
	AdjustedAlpha        float64             `json:"adjusted_alpha"`
	DesignEffect         float64             `json:"design_effect"`
	RequiredRootsPerArm  int                 `json:"required_roots_per_arm"`
	EffectiveCompleteN   int                 `json:"effective_complete_n"`
	AchievedJointPower   float64             `json:"achieved_joint_power"`
	AcceptanceGatePower  float64             `json:"acceptance_gate_power"`
	TokenGatePower       float64             `json:"token_gate_power"`
	CostGatePower        float64             `json:"cost_gate_power"`
	BindingGate          string              `json:"binding_gate"`
	TotalRootRuns9Arms   int                 `json:"total_root_runs_9_arms"`
	ForecastTotalCalls   int64               `json:"forecast_total_calls"`
	ForecastTotalTokens  int64               `json:"forecast_total_tokens"`
	ForecastTotalCostUSD float64             `json:"forecast_total_cost_usd"`
	ForecastWallHours    float64             `json:"forecast_wall_hours"`
}

// EstimatePower simulates matched-block trials to find the smallest root sample size
// per arm achieving >= TargetPower (default 90%) on the binding promotion gate.
func EstimatePower(cfg PowerAnalysisConfig) (PowerAnalysisResult, error) {
	alpha := cfg.Alpha
	if alpha <= 0 || alpha >= 0.5 {
		alpha = 0.05
	}
	numCohorts := cfg.NumCohorts
	if numCohorts <= 0 {
		numCohorts = 1
	}
	adjAlpha := ApplyMultiplicityCorrection(alpha, cfg.Multiplicity, numCohorts, 0)
	zCrit := normalInvCDF(1.0 - adjAlpha)
	out, err := TryF5ExpEstimatePower(PowerCfgIn{
		BaselineAcceptance: cfg.BaselineAcceptance, PairedDiscordanceRate: cfg.PairedDiscordanceRate,
		ExpectedAcceptanceDiff: cfg.ExpectedAcceptanceDiff, AcceptanceMargin: cfg.AcceptanceMargin,
		ExpectedTokenReduction: cfg.ExpectedTokenReduction, TargetTokenReduction: cfg.TargetTokenReduction,
		ExpectedCostReduction: cfg.ExpectedCostReduction, TargetCostReduction: cfg.TargetCostReduction,
		CostCv: cfg.CostCV, ClusterSize: int64(cfg.ClusterSize), ClusterIcc: cfg.ClusterICC,
		MissingnessRate: cfg.MissingnessRate, TargetPower: cfg.TargetPower, Alpha: cfg.Alpha,
		NumCohorts: int64(cfg.NumCohorts), Simulations: int64(cfg.Simulations), Seed: cfg.Seed,
		AdjAlpha: adjAlpha, ZCrit: zCrit, AvgCallsPerRoot: cfg.AvgCallsPerRoot,
		BaselineTokensPerAcc: cfg.BaselineTokensPerAcc, AvgCostUsdPerRoot: cfg.AvgCostUSDPerRoot,
		AvgWallSecondsPerRoot: cfg.AvgWallSecondsPerRoot,
	})
	if err != nil {
		return PowerAnalysisResult{}, fmt.Errorf("%w: %v", ErrInvalidRecord, err)
	}
	if !out.Ok {
		return PowerAnalysisResult{}, fmt.Errorf("%w: %s", ErrInvalidRecord, out.ErrMsg)
	}
	cfg.TargetPower, cfg.Alpha, cfg.NumCohorts, cfg.Simulations = out.TargetPower, out.Alpha, int(out.NumCohorts), int(out.Simulations)
	cfg.ClusterSize, cfg.CostCV, cfg.Seed = int(out.ClusterSize), out.CostCv, out.Seed
	return PowerAnalysisResult{
		SchemaVersion: ExperimentSchemaVersion, Config: cfg, AdjustedAlpha: adjAlpha, DesignEffect: out.DesignEffect,
		RequiredRootsPerArm: int(out.RequiredRootsPerArm), EffectiveCompleteN: int(out.EffectiveCompleteN),
		AchievedJointPower: out.AchievedJointPower, AcceptanceGatePower: out.AcceptanceGatePower,
		TokenGatePower: out.TokenGatePower, CostGatePower: out.CostGatePower, BindingGate: out.BindingGate,
		TotalRootRuns9Arms: int(out.TotalRootRuns9Arms), ForecastTotalCalls: out.ForecastTotalCalls,
		ForecastTotalTokens: out.ForecastTotalTokens, ForecastTotalCostUSD: out.ForecastTotalCostUsd,
		ForecastWallHours: out.ForecastWallHours,
	}, nil
}

// PercentileFloat64 returns the linear-interpolated p-th quantile (p in [0,1]).
func PercentileFloat64(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	if len(vals) <= 8192 {
		if v, err := TryF5PercentileF64(vals, p); err == nil {
			return v
		}
	}
	cp := slices.Clone(vals)
	slices.Sort(cp)
	if p <= 0 {
		return cp[0]
	}
	if p >= 1 {
		return cp[len(cp)-1]
	}
	pos := p * float64(len(cp)-1)
	lo, hi := int(math.Floor(pos)), int(math.Ceil(pos))
	if lo == hi {
		return cp[lo]
	}
	frac := pos - float64(lo)
	return cp[lo]*(1.0-frac) + cp[hi]*frac
}

// normalInvCDF approximates the standard normal inverse CDF (Acklam rational approximation).
func normalInvCDF(p float64) float64 {
	t, err := TryF5NormalInvCdf(p)
	if err != nil {
		return math.NaN()
	}
	if t.F1 < 0 {
		return math.Inf(-1)
	}
	if t.F1 > 0 {
		return math.Inf(1)
	}
	return t.F0
}
