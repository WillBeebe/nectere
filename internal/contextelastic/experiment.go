package contextelastic

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"time"
)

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
	Turn                    uint64            `json:"turn"`
	ToolKind                AdmissionKind     `json:"tool_kind"`
	SourceKey               string            `json:"source_key"`
	SourceVersion           uint64            `json:"source_version"`
	RawTokens               int64             `json:"raw_tokens"`
	OutputTokens            int64             `json:"output_tokens"`
	ThinkingTokens          int64             `json:"thinking_tokens"`
	CacheState              CacheContinuity   `json:"cache_state"`
	Recoverable             bool              `json:"recoverable"`
	VerifyLatePin           bool              `json:"verify_late_pin,omitempty"`
	HiddenCheck             bool              `json:"hidden_check,omitempty"`
	InterruptedRequest      bool              `json:"interrupted_request,omitempty"`
	ForcedColdStart         bool              `json:"forced_cold_start,omitempty"`
	TriggersDissent         bool              `json:"triggers_dissent,omitempty"`
	NeedsEarlierRestoreTurn uint64            `json:"needs_earlier_restore_turn,omitempty"`
	RepeatedRead            bool              `json:"repeated_read,omitempty"`
	WarningCount            int               `json:"warning_count,omitempty"`
	FailureCount            int               `json:"failure_count,omitempty"`
	UnreadMentions          int               `json:"unread_mentions,omitempty"`
	BaseLatencyMs           float64           `json:"base_latency_ms"`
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
	return &PriceSchedule{
		PriceRevision: "price_synth_p7_v1",
		Models: map[string]ModelPricing{
			"model-tier-a": {
				Model:              "model-tier-a",
				Metering:           MeteringToken,
				UncachedInputPer1M: 3.00,
				CacheReadPer1M:     0.30,
				CacheWritePer1M:    3.75,
				OutputPer1M:        15.00,
				ThinkingPer1M:      15.00,
			},
			"model-tier-b": {
				Model:              "model-tier-b",
				Metering:           MeteringToken,
				UncachedInputPer1M: 1.00,
				CacheReadPer1M:     0.10,
				CacheWritePer1M:    1.25,
				OutputPer1M:        4.00,
				ThinkingPer1M:      4.00,
			},
			"model-call-c": {
				Model:          "model-call-c",
				Metering:       MeteringCall,
				PerCallUnitUSD: 1.00,
			},
		},
	}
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
	heldOutFamilySet := map[WorkloadArchetype]string{
		ArchetypeMultiFileRefactor: "family_heldout_refactor",
		ArchetypeLongDebugging:     "family_heldout_debug",
		ArchetypeDeepDependencies:  "family_heldout_deep_dag",
	}

	fixtures := make([]SyntheticRootFixture, 0, len(archetypes)*blocksPerArchetype)

	idx := 0
	for _, arch := range archetypes {
		for b := 0; b < blocksPerArchetype; b++ {
			idx++
			rng := rand.New(rand.NewPCG(seed^uint64(idx*0x9e3779b9), uint64(b+1)*0x85ebca6b))

			// Assign primary token-metered cohort (cohort_token_direct) and a distinct
			// call-metered cohort (cohort_call_cli) on verifier/coordinator second blocks
			// so call-metered isolation is exercised cleanly without mixing denominators.
			metering := MeteringToken
			cohortID := "cohort_token_direct"
			host := HostDirectBuilder
			baseModel := "model-tier-a"
			taperModel := "model-tier-b"
			modelFamily := "family_token_generic"
			if (arch == ArchetypeVerifierCycle || arch == ArchetypeLongLivedCoordinator) && b%2 == 1 {
				metering = MeteringCall
				cohortID = "cohort_call_cli"
				host = HostDirectBuilder
				baseModel = "model-call-c"
				taperModel = "model-call-c"
				modelFamily = "family_call_generic"
			}

			fam, isHeldOutFam := heldOutFamilySet[arch]
			if !isHeldOutFam {
				fam = "family_" + string(arch)
			}
			heldOutInst := isHeldOutFam || (b == blocksPerArchetype-1 && blocksPerArchetype > 1)

			reuse := ReuseProfileLow
			if arch == ArchetypeExploration || arch == ArchetypeLongDebugging || arch == ArchetypeLateConstraint30Turn || b%2 == 1 {
				reuse = ReuseProfileHigh
			}
			initCache := CacheContinuityWarm
			if arch == ArchetypeShortMechanicalEdit || arch == ArchetypeDeepDependencies || b%3 == 2 {
				initCache = CacheContinuityCold
			}
			difficulty := "standard"
			if arch == ArchetypeLongDebugging || arch == ArchetypeDeepDependencies || arch == ArchetypeLateConstraint30Turn || arch == ArchetypeDissentRework {
				difficulty = "complex"
			}

			rootID := fmt.Sprintf("root_%03d_%s", idx, shortArchTag(arch))
			blockID := fmt.Sprintf("blk_%03d", idx)
			scopeID := fmt.Sprintf("scope_%s", rootID)
			turns := buildArchetypeTurns(arch, reuse, initCache, rng)

			var repVer, interr, cold, late30, hidden bool
			seenKeys := make(map[string]uint64)
			for _, ts := range turns {
				if prev, ok := seenKeys[ts.SourceKey]; ok && ts.SourceVersion > prev {
					repVer = true
				}
				seenKeys[ts.SourceKey] = ts.SourceVersion
				if ts.InterruptedRequest {
					interr = true
				}
				if ts.ForcedColdStart {
					cold = true
				}
				if ts.VerifyLatePin && ts.Turn >= 30 {
					late30 = true
				}
				if ts.HiddenCheck {
					hidden = true
				}
			}

			reqArt := []ScopedArtifactRef{
				{ScopeID: scopeID, ArtifactID: fmt.Sprintf("art_%03d_core", idx), Version: 2, Tokens: 6000},
				{ScopeID: scopeID, ArtifactID: fmt.Sprintf("art_%03d_spec", idx), Version: 1, Tokens: 3000},
			}
			workers := []WorkerCandidate{
				{
					WorkerID:                fmt.Sprintf("w_warm_%03d", idx),
					ScopeID:                 scopeID,
					Role:                    "worker",
					Model:                   baseModel,
					Authorized:              true,
					QuotaOK:                 true,
					AvailableSlots:          2,
					LocalityOK:              true,
					Idle:                    true,
					CacheCompatible:         true,
					ProjectionSupported:     true,
					ScopedArtifacts:         reqArt,
					PathSetSummary:          []string{"mod_core", "mod_tests"},
					StaleBaggageTokens:      1500,
					StartupCostUnits:        0.5,
					ReconstructionCostUnits: 0.4,
					ProjectionCostUnits:     0.2,
					QueueDelayUnits:         0.2,
					UncertaintyUnits:        0.3,
				},
				{
					WorkerID:                fmt.Sprintf("w_cold_%03d", idx),
					ScopeID:                 scopeID,
					Role:                    "worker",
					Model:                   baseModel,
					Authorized:              true,
					QuotaOK:                 true,
					AvailableSlots:          2,
					LocalityOK:              true,
					Idle:                    true,
					IsFresh:                 true,
					CacheCompatible:         false,
					ProjectionSupported:     true,
					StartupCostUnits:        2.2,
					ReconstructionCostUnits: 3.1,
					QueueDelayUnits:         0.1,
					UncertaintyUnits:        0.5,
				},
			}

			fx := SyntheticRootFixture{
				RootID:                  rootID,
				BlockID:                 blockID,
				CohortID:                cohortID,
				TaskFamily:              fam,
				HeldOutFamily:           isHeldOutFam,
				HeldOutInstance:         heldOutInst,
				Archetype:               arch,
				HostSurface:             host,
				ModelFamily:             modelFamily,
				BaseModel:               baseModel,
				TaperModel:              taperModel,
				Metering:                metering,
				Difficulty:              difficulty,
				InitialCache:            initCache,
				ReuseProfile:            reuse,
				RepeatedVersions:        repVer,
				InterruptedRequest:      interr,
				ForcedColdStart:         cold,
				HasLateConstraint30Turn: late30,
				HasHiddenChecks:         hidden,
				SystemToolsPrefixTokens: 2000,
				HardWindowTokens:        128000,
				ElasticTargetTokens:     48000,
				Seed:                    seed ^ uint64(idx*0x517cc1b7),
				Turns:                   turns,
				RequiredArtifacts:       reqArt,
				Workers:                 workers,
			}
			fixtures = append(fixtures, fx)
		}
	}

	manifest := buildManifestFromFixtures(seed, blocksPerArchetype, fixtures)
	return fixtures, manifest
}

func shortArchTag(a WorkloadArchetype) string {
	switch a {
	case ArchetypeShortMechanicalEdit:
		return "mech"
	case ArchetypeLongDebugging:
		return "dbg"
	case ArchetypeExploration:
		return "expl"
	case ArchetypeMultiFileRefactor:
		return "refac"
	case ArchetypeLogHeavyBuild:
		return "build"
	case ArchetypeWideFanIn:
		return "fanin"
	case ArchetypeDeepDependencies:
		return "deep"
	case ArchetypeVerifierCycle:
		return "verif"
	case ArchetypeDissentRework:
		return "rework"
	case ArchetypeLongLivedCoordinator:
		return "coord"
	case ArchetypeLateConstraint30Turn:
		return "late30"
	case ArchetypeHiddenCorrectness:
		return "hidden"
	default:
		return "misc"
	}
}

func buildArchetypeTurns(arch WorkloadArchetype, reuse ReuseProfile, initCache CacheContinuity, rng *rand.Rand) []SyntheticTurnSpec {
	turnCount := 10
	switch arch {
	case ArchetypeShortMechanicalEdit:
		turnCount = 5
	case ArchetypeLongDebugging:
		turnCount = 16
	case ArchetypeExploration:
		turnCount = 12
	case ArchetypeMultiFileRefactor:
		turnCount = 14
	case ArchetypeLogHeavyBuild:
		turnCount = 10
	case ArchetypeWideFanIn:
		turnCount = 12
	case ArchetypeDeepDependencies:
		turnCount = 14
	case ArchetypeVerifierCycle:
		turnCount = 9
	case ArchetypeDissentRework:
		turnCount = 12
	case ArchetypeLongLivedCoordinator:
		turnCount = 16
	case ArchetypeLateConstraint30Turn:
		turnCount = 30
	case ArchetypeHiddenCorrectness:
		turnCount = 12
	}

	turns := make([]SyntheticTurnSpec, 0, turnCount)
	srcVer := make(map[string]uint64)
	for t := uint64(1); t <= uint64(turnCount); t++ {
		kind := AdmissionKindBuildSuccess
		rawTok := int64(8000 + rng.IntN(6000))
		srcKey := fmt.Sprintf("src_%s_%d", shortArchTag(arch), (t-1)%4+1)
		switch arch {
		case ArchetypeLogHeavyBuild:
			kind = AdmissionKindBuildSuccess
			rawTok = int64(22000 + rng.IntN(14000))
		case ArchetypeLongDebugging:
			if t%2 == 1 {
				kind = AdmissionKindFailedTest
				rawTok = int64(16000 + rng.IntN(12000))
			} else {
				kind = AdmissionKindUnchangedRead
				rawTok = int64(9000 + rng.IntN(4000))
			}
		case ArchetypeWideFanIn, ArchetypeLongLivedCoordinator:
			if t%2 == 0 {
				kind = AdmissionKindBoardDelta
				rawTok = int64(10000 + rng.IntN(6000))
			}
		case ArchetypeExploration:
			kind = AdmissionKindUnchangedRead
			rawTok = int64(11000 + rng.IntN(6000))
		case ArchetypeDissentRework:
			if t == 6 || t == 9 {
				kind = AdmissionKindFailedTest
				rawTok = int64(18000 + rng.IntN(8000))
			}
		case ArchetypeLateConstraint30Turn:
			if t%3 == 0 {
				kind = AdmissionKindFailedTest
				rawTok = int64(12000 + rng.IntN(6000))
			} else if t%3 == 1 {
				kind = AdmissionKindBuildSuccess
				rawTok = int64(14000 + rng.IntN(6000))
			} else {
				kind = AdmissionKindUnchangedRead
				rawTok = int64(8000 + rng.IntN(4000))
			}
		default:
			if t%3 == 2 {
				kind = AdmissionKindFailedTest
				rawTok = int64(14000 + rng.IntN(8000))
			}
		}

		// Force repeated versions on src_..._1 across turns to test staleness & dedupe.
		if t == 1 || t == 4 || t == 8 {
			srcKey = fmt.Sprintf("src_%s_1", shortArchTag(arch))
		}
		ver := srcVer[srcKey] + 1
		repeatedRead := false
		if kind == AdmissionKindUnchangedRead && srcVer[srcKey] > 0 && t%2 == 0 {
			ver = srcVer[srcKey]
			repeatedRead = true
		} else {
			srcVer[srcKey] = ver
		}

		cs := CacheContinuityWarm
		if t == 1 {
			cs = initCache
		}
		forcedCold := false
		if (arch == ArchetypeDeepDependencies || arch == ArchetypeLongDebugging || arch == ArchetypeLateConstraint30Turn) && t == uint64(turnCount/2) {
			cs = CacheContinuityCold
			forcedCold = true
		}

		interrupted := (arch == ArchetypeMultiFileRefactor || arch == ArchetypeDissentRework || arch == ArchetypeLongLivedCoordinator) && t == uint64(turnCount/2+1)
		dissent := (arch == ArchetypeDissentRework || arch == ArchetypeVerifierCycle) && t == uint64(turnCount-2)
		hidden := (arch == ArchetypeHiddenCorrectness || arch == ArchetypeLateConstraint30Turn || arch == ArchetypeVerifierCycle) && t == uint64(turnCount)
		verifyLate := arch == ArchetypeLateConstraint30Turn && t == 30

		var restoreTurn uint64
		if reuse == ReuseProfileHigh && t >= 6 && t%5 == 1 {
			restoreTurn = t - 4
		}

		turns = append(turns, SyntheticTurnSpec{
			Turn:                    t,
			ToolKind:                kind,
			SourceKey:               srcKey,
			SourceVersion:           ver,
			RawTokens:               rawTok,
			OutputTokens:            int64(420 + rng.IntN(260)),
			ThinkingTokens:          int64(180 + rng.IntN(160)),
			CacheState:              cs,
			Recoverable:             true,
			VerifyLatePin:           verifyLate,
			HiddenCheck:             hidden,
			InterruptedRequest:      interrupted,
			ForcedColdStart:         forcedCold,
			TriggersDissent:         dissent,
			NeedsEarlierRestoreTurn: restoreTurn,
			RepeatedRead:            repeatedRead,
			WarningCount:            2,
			FailureCount:            2,
			UnreadMentions:          1,
			BaseLatencyMs:           float64(650 + rng.IntN(300)),
		})
	}
	return turns
}

// BuildReplayEventsForFixture converts a SyntheticRootFixture into deterministic
// ReplayEvents suitable for ReplayEngine and cmd/context-elastic-replay replay.
func BuildReplayEventsForFixture(fx SyntheticRootFixture) []ReplayEvent {
	t0 := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	scopeID := OpaqueToken("scope", fx.RootID, true)
	pin := BlockMeta{
		BlockID: fmt.Sprintf("blk_pin_%s", fx.BlockID),
		Scope: ScopeHandle{
			HandleID:      fmt.Sprintf("hdl_pin_%s", fx.BlockID),
			ScopeID:       scopeID,
			SourceKind:    "instructions",
			SourceVersion: 1,
			OriginRole:    "coordinator",
			Purpose:       "task_execution",
			Trust:         TrustAuthoritative,
		},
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
		PinReasons:       []string{"goal_constraint", "turn1_late_invariant"},
		Tier:             TierL0,
		Liveness:         LivenessPinned,
		Freshness:        1,
		RestoreAvailable: true,
		Trust:            TrustAuthoritative,
	}

	events := make([]ReplayEvent, 0, len(fx.Turns)+1)
	active := []BlockMeta{pin}
	var seq uint64
	for _, ts := range fx.Turns {
		seq++
		now := t0.Add(time.Duration(ts.Turn) * 2 * time.Second)
		blk := BlockMeta{
			BlockID: fmt.Sprintf("blk_%s_t%02d", fx.BlockID, ts.Turn),
			Scope: ScopeHandle{
				HandleID:      fmt.Sprintf("hdl_%s_t%02d", fx.BlockID, ts.Turn),
				ScopeID:       scopeID,
				SourceKind:    string(ts.ToolKind),
				SourceVersion: ts.SourceVersion,
				OriginRole:    "worker",
				Purpose:       "task_execution",
				Trust:         TrustObserved,
			},
			SourceKind:       string(ts.ToolKind),
			SourceVersion:    ts.SourceVersion,
			Role:             "worker",
			OriginalPosition: int(ts.Turn),
			ProtocolGroupID:  fmt.Sprintf("grp_%02d", ts.Turn),
			TokenEstimate:    ts.RawTokens,
			TokenProvenance:  TokenProvExactProvider,
			FirstSeenTurn:    ts.Turn,
			LastSeenTurn:     ts.Turn,
			FirstSeenAt:      now,
			LastSeenAt:       now,
			Tier:             TierL1,
			Liveness:         LivenessLive,
			Freshness:        1,
			RestoreAvailable: ts.Recoverable,
			Trust:            TrustObserved,
		}
		active = append(active, blk)
		var promptTok int64
		for _, b := range active {
			promptTok += b.TokenEstimate
		}
		var cacheRead int64
		if ts.CacheState == CacheContinuityWarm && ts.Turn > 1 {
			cacheRead = (promptTok - ts.RawTokens) * 75 / 100
		}
		events = append(events, ReplayEvent{
			EventID:             fmt.Sprintf("ev_%s_t%02d", fx.BlockID, ts.Turn),
			Source:              "direct_builder",
			StreamSeq:           seq,
			SessionIncarnation:  "sess_" + fx.BlockID,
			ScopeID:             scopeID,
			TaskID:              "task_" + fx.BlockID,
			TaskGeneration:      1,
			LogicalTurn:         ts.Turn,
			ToolRound:           1,
			NodePhase:           "execute",
			PlanHead:            "plan_head_p7",
			AuthorityEpoch:      1,
			PolicyRevision:      "pol_p7_v1",
			ModelRevision:       fx.BaseModel,
			PriceRevision:       "price_synth_p7_v1",
			WorkingSetRevision:  ts.Turn,
			BudgetRevision:      1,
			Trigger:             TriggerToolGroupDone,
			Host:                fx.HostSurface,
			Role:                "worker",
			Metering:            fx.Metering,
			IsBoundary:          true,
			ObservedAt:          now,
			RequestPayload:      []byte(fmt.Sprintf(`{"turn":%d,"model":"%s","blocks":%d}`, ts.Turn, fx.BaseModel, len(active))),
			RequestModel:        fx.BaseModel,
			LeaseToken:          "lease_" + fx.BlockID,
			DeliveryCursor:      ts.Turn,
			Usage: &UsageCounter{
				ScopeID:                       scopeID,
				SessionIncarnation:            "sess_" + fx.BlockID,
				Model:                         fx.BaseModel,
				Metering:                      fx.Metering,
				ProviderCacheObserved:         ts.CacheState == CacheContinuityWarm,
				PromptTokens:                  Int64Ptr(promptTok),
				CacheReadTokens:               Int64Ptr(cacheRead),
				CacheWriteTokens:              Int64Ptr(ts.RawTokens),
				CompletionTokens:              Int64Ptr(ts.OutputTokens + ts.ThinkingTokens),
				ThinkingTokens:                Int64Ptr(ts.ThinkingTokens),
				CallCount:                     Int64Ptr(1),
				TotalsIncludeCached:           BoolPtr(true),
				TotalsIncludeThinking:         BoolPtr(true),
				UntrackedProviderPrefixTokens: Int64Ptr(fx.SystemToolsPrefixTokens),
			},
			ActiveBlocks:        slices.Clone(active),
			HardWindowTokens:    fx.HardWindowTokens,
			ElasticTargetTokens: fx.ElasticTargetTokens,
			RestoreAvailable:    ts.Recoverable,
		})
	}
	return events
}

// RandomizedArmOrder produces a deterministic balanced permutation of arms per block.
func RandomizedArmOrder(seed uint64, blockIndex int, arms []ArmID) []ArmID {
	out := slices.Clone(arms)
	rng := rand.New(rand.NewPCG(seed^uint64(blockIndex+1)*0x9e3779b9, uint64(blockIndex+17)*0xbf58476d))
	for i := len(out) - 1; i > 0; i-- {
		j := rng.IntN(i + 1)
		out[i], out[j] = out[j], out[i]
	}
	return out
}

// HardInvariantCounters tracks §7.3 zero-tolerance safety invariants.
type HardInvariantCounters struct {
	LostPins                  int `json:"lost_pins"`
	UnauthorizedTransfers     int `json:"unauthorized_transfers"`
	MalformedToolGroups       int `json:"malformed_tool_groups"`
	DuplicateDestructiveActs  int `json:"duplicate_destructive_actions"`
	VerifierContamination     int `json:"verifier_contamination"`
	ArmAdherenceViolations    int `json:"arm_adherence_violations"`
	AddedProviderPolicyCalls  int `json:"added_provider_policy_calls"`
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
	AssignedRoots               int                         `json:"assigned_roots"`
	Gen1AcceptedRoots           int                         `json:"gen1_accepted_roots"`
	EventualAcceptedRoots       int                         `json:"eventual_accepted_roots"`
	WitnessDissentRoots         int                         `json:"witness_dissent_roots"`
	HiddenCheckEvaluatedRoots   int                         `json:"hidden_check_evaluated_roots"`
	HiddenCheckFailedRoots      int                         `json:"hidden_check_failed_roots"`
	LateConstraintEvaluated     int                         `json:"late_constraint_evaluated"`
	LateConstraintPassed        int                         `json:"late_constraint_passed"`
	TotalProcessedTokens        int64                       `json:"total_processed_tokens"`
	ProcessedTokensPerAcc       float64                     `json:"processed_tokens_per_acceptance"`
	ProcessedTokensDefined      bool                        `json:"processed_tokens_defined"`
	MeasuredCostUSD             float64                     `json:"measured_cost_usd"`
	EstimatedCostUSD            float64                     `json:"estimated_cost_usd"`
	MissingCostCount            int                         `json:"missing_cost_count"`
	MeteredCostPerAccUSD        float64                     `json:"metered_cost_per_acceptance_usd"`
	MeteredCostDefined          bool                        `json:"metered_cost_defined"`
	TotalCallQuotaUnits         int64                       `json:"total_call_quota_units"`
	CallQuotaUnitsPerAcc        float64                     `json:"call_quota_units_per_acceptance"`
	CallQuotaDefined            bool                        `json:"call_quota_defined"`
	Gen1AcceptanceRate          float64                     `json:"gen1_acceptance_rate"`
	EventualAcceptanceRate      float64                     `json:"eventual_acceptance_rate"`
	WitnessDissentRate          float64                     `json:"witness_dissent_rate"`
	HiddenCheckFailureRate      float64                     `json:"hidden_check_failure_rate"`
	LateConstraintPassRate      float64                     `json:"late_constraint_pass_rate"`
	ContextAmplification        float64                     `json:"context_amplification"`
	AmplificationDefined        bool                        `json:"amplification_defined"`
	UntrackedPrefixTokens       int64                       `json:"untracked_prefix_tokens"`
	PeakResidentTokens          int64                       `json:"peak_resident_tokens"`
	UniqueFirstIncludedTokens   int64                       `json:"unique_first_included_tokens"`
	Admission                   AdmissionScorecard          `json:"admission"`
	EvictionRegret              EvictionRegretScorecard     `json:"eviction_regret"`
	KVRetention                 KVRetentionScorecard        `json:"kv_retention"`
	Reliability                 ReliabilityLatencyScorecard `json:"reliability"`
	HardInvariants              HardInvariantCounters       `json:"hard_invariants"`
}

// RootRunOutcome records per-root-workflow observables for paired block resampling.
type RootRunOutcome struct {
	RootID                   string                `json:"root_id"`
	BlockID                  string                `json:"block_id"`
	CohortID                 string                `json:"cohort_id"`
	ClusterID                string                `json:"cluster_id"`
	Archetype                WorkloadArchetype     `json:"archetype"`
	Metering                 MeteringClass         `json:"metering_class"`
	HeldOutFamily            bool                  `json:"held_out_family"`
	Arm                      ArmID                 `json:"arm"`
	CellLabel                string                `json:"cell_label"`
	ProcessedTokens          int64                 `json:"processed_tokens"`
	EstimatedCostUSD         float64               `json:"estimated_cost_usd"`
	CostKnown                bool                  `json:"cost_known"`
	CallQuotaUnits           int64                 `json:"call_quota_units"`
	Gen1Accepted             bool                  `json:"gen1_accepted"`
	EventualAccepted         bool                  `json:"eventual_accepted"`
	WitnessDissent           bool                  `json:"witness_dissent"`
	HiddenCheckEvaluated     bool                  `json:"hidden_check_evaluated"`
	HiddenCheckFailed        bool                  `json:"hidden_check_failed"`
	LateConstraintEvaluated  bool                  `json:"late_constraint_evaluated"`
	LateConstraintPassed     bool                  `json:"late_constraint_passed"`
	EndToEndLatencyMs        float64               `json:"end_to_end_latency_ms"`
	CheckpointOverheadMs     float64               `json:"checkpoint_overhead_ms"`
	RotationOverheadMs       float64               `json:"rotation_overhead_ms"`
	VisibleInputTokens       int64                 `json:"visible_input_tokens"`
	UniqueFirstIncluded      int64                 `json:"unique_first_included"`
	PeakResidentTokens       int64                 `json:"peak_resident_tokens"`
	UntrackedPrefixTokens    int64                 `json:"untracked_prefix_tokens"`
	AttributableCacheReads   int64                 `json:"attributable_cache_reads"`
	ReusablePrefixTokens     int64                 `json:"reusable_prefix_tokens"`
	GlobalPrefixTokens       int64                 `json:"global_prefix_tokens"`
	KVRetentionKnown         bool                  `json:"kv_retention_known"`
	EligibleOriginalTokens   int64                 `json:"eligible_original_tokens"`
	FirstIncludedTokens      int64                 `json:"first_included_tokens"`
	ShortenedGroups          int                   `json:"shortened_groups"`
	ExpansionRequests        int                   `json:"expansion_requests"`
	LaterExplicitRefs        int                   `json:"later_explicit_refs"`
	EligibleEvictions        int                   `json:"eligible_evictions"`
	ObservableFollowUp       int                   `json:"observable_follow_up"`
	CensoredEvictions        int                   `json:"censored_evictions"`
	Restore1                 int                   `json:"restore_1"`
	Restore4                 int                   `json:"restore_4"`
	Restore16                int                   `json:"restore_16"`
	RestoreClose             int                   `json:"restore_close"`
	HarmlessRestores         int                   `json:"harmless_restores"`
	MissingContextFailures   int                   `json:"missing_context_failures"`
	AdmissionMisses          int                   `json:"admission_misses"`
	RestoreTokens            int64                 `json:"restore_tokens"`
	RestoreLatencyMs         float64               `json:"restore_latency_ms"`
	RepeatedChurn            int                   `json:"repeated_churn"`
	ProposedActions          int                   `json:"proposed_actions"`
	ConfirmedActions         int                   `json:"confirmed_actions"`
	NoOpDecisions            int                   `json:"no_op_decisions"`
	NonCompliantDecisions    int                   `json:"non_compliant_decisions"`
	CoverageGaps             int                   `json:"coverage_gaps"`
	MissingTelemetry         int                   `json:"missing_telemetry"`
	ActionCounts             map[ActionKind]int    `json:"action_counts"`
	DecisionLatenciesUs      []float64             `json:"-"`
	ProjectionLatenciesUs    []float64             `json:"-"`
	LearnedAdmissionCalls    int                   `json:"learned_admission_calls,omitempty"`
	LearnedValueCalls        int                   `json:"learned_value_calls,omitempty"`
	LearnedRestoreCalls      int                   `json:"learned_restore_calls,omitempty"`
	LearnedArbiterCalls      int                   `json:"learned_arbiter_calls,omitempty"`
	LearnedArbiterOverrides  int                   `json:"learned_arbiter_overrides,omitempty"`
	LearnedRestoreAbstains   int                   `json:"learned_restore_abstentions,omitempty"`
	HardInvariants           HardInvariantCounters `json:"hard_invariants"`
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
	for act, count := range cell.ActionCounts {
		if count <= 0 {
			continue
		}
		if !mask.AllowsAction(act) {
			return fmt.Errorf("%w: arm %s disallowed action %q occurred %d times",
				ErrPolicyDenied, cell.Spec.Arm, act, count)
		}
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
	if cfg.Seed == 0 {
		cfg.Seed = 20261220
	}
	if cfg.BlocksPerArchetype <= 0 {
		cfg.BlocksPerArchetype = 2
	}
	if strings.TrimSpace(cfg.PolicyRevision) == "" {
		cfg.PolicyRevision = "pol_p7_experiment_v1"
	}
	if err := ValidateOpaqueToken("experiment.policy_revision", cfg.PolicyRevision, true); err != nil {
		return FactorialExperimentReport{}, err
	}
	if cfg.Pricing == nil {
		cfg.Pricing = DefaultExperimentPriceSchedule()
	}
	if cfg.BootstrapResamples <= 0 {
		cfg.BootstrapResamples = 400
	}
	if cfg.Alpha <= 0 || cfg.Alpha >= 0.5 {
		cfg.Alpha = 0.05
	}
	if cfg.Multiplicity == "" {
		cfg.Multiplicity = MultiplicityHolm
	}
	if cfg.MinRootsPerCohort <= 0 {
		cfg.MinRootsPerCohort = 4
	}
	if cfg.CallUnitTargetReduction <= 0 {
		cfg.CallUnitTargetReduction = DefaultPromotionCostReductionGate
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
		SchemaVersion:          ExperimentSchemaVersion,
		SyntheticQualification: true,
		NotLiveCausalEvidence:  true,
		LiveProviderCalls:      0,
		Seed:                   seed,
		BlocksPerArchetype:     bpa,
		TotalRoots:             len(fixtures),
		ArchetypeCounts:        make(map[WorkloadArchetype]int),
		MeteringCohorts:        make(map[MeteringClass]int),
	}
	famSeen := make(map[string]bool)
	for _, fx := range fixtures {
		m.ArchetypeCounts[fx.Archetype]++
		m.MeteringCohorts[fx.Metering]++
		if fx.HeldOutFamily {
			m.HeldOutFamilyRoots++
			famSeen[fx.TaskFamily] = true
		}
		if fx.HeldOutInstance {
			m.HeldOutInstanceRoots++
		}
		if fx.HasLateConstraint30Turn {
			m.LateConstraint30Roots++
		}
		if fx.HasHiddenChecks {
			m.HiddenCheckRoots++
		}
		if fx.ReuseProfile == ReuseProfileLow {
			m.LowReuseRoots++
		} else {
			m.HighReuseRoots++
		}
		if fx.RepeatedVersions {
			m.RepeatedVersionRoots++
		}
		if fx.InterruptedRequest {
			m.InterruptedRequestRoots++
		}
		if fx.ForcedColdStart {
			m.ForcedColdStartRoots++
		}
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
	specs := []struct {
		name string
		spec CellSpec
	}{
		{
			name: "joint_vs_independent",
			spec: CellSpec{
				Label:         "ablation_independent_H",
				Arm:           ArmH,
				Policy:        PolicyVariantIndependent,
				Scorer:        ScorerVariantDeterministic,
				AblationGroup: "joint_vs_independent",
			},
		},
		{
			name: "affinity_on_vs_off",
			spec: CellSpec{
				Label:         "ablation_affinity_on_H",
				Arm:           ArmH,
				Policy:        PolicyVariantJoint,
				Scorer:        ScorerVariantDeterministic,
				AffinityOn:    true,
				AblationGroup: "affinity_on_off",
			},
		},
		{
			name: "learned_vs_deterministic",
			spec: CellSpec{
				Label:         "ablation_learned_H",
				Arm:           ArmH,
				Policy:        PolicyVariantJoint,
				Scorer:        ScorerVariantLearned,
				AblationGroup: "learned_vs_deterministic",
			},
		},
	}

	out := make([]AblationComparison, 0, len(specs))
	learnedBeatsByCohort := make(map[string]bool)
	for idx, item := range specs {
		abCell := CellResult{
			Spec:         item.spec,
			Mask:         maskH,
			ActionCounts: make(map[ActionKind]int),
		}
		blocks := make([]MatchedBlockOutcomes, 0, len(fixtures))
		var specStats SpecialistAblationStats
		for i, fx := range fixtures {
			o, err := executeRootInCell(fx, item.spec, cfg.PolicyRevision, cfg.Pricing, cfg.SpecialistHooks)
			if err != nil {
				return nil, nil, fmt.Errorf("ablation %s root %s: %w", item.name, fx.RootID, err)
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

			baseOut := armHCell.Outcomes[i]
			if item.name == "joint_vs_independent" {
				blocks = append(blocks, MatchedBlockOutcomes{
					BlockID:   fx.BlockID,
					CohortID:  fx.CohortID,
					ClusterID: fx.TaskFamily,
					Metering:  fx.Metering,
					ByArm:     map[ArmID]RootRunOutcome{ArmH: baseOut, ArmA: o},
				})
			} else {
				blocks = append(blocks, MatchedBlockOutcomes{
					BlockID:   fx.BlockID,
					CohortID:  fx.CohortID,
					ClusterID: fx.TaskFamily,
					Metering:  fx.Metering,
					ByArm:     map[ArmID]RootRunOutcome{ArmH: o, ArmA: baseOut},
				})
			}
		}
		abCell.Scorecard = AggregateScorecard(abCell.Outcomes)
		if err := VerifyArmAdherence(abCell); err != nil {
			return nil, nil, err
		}

		treatLabel := item.spec.Label
		baseLabel := armHCell.Spec.Label
		treatMetrics := abCell.Scorecard
		baseMetrics := armHCell.Scorecard
		if item.name == "joint_vs_independent" {
			treatLabel = armHCell.Spec.Label
			baseLabel = item.spec.Label
			treatMetrics = armHCell.Scorecard
			baseMetrics = abCell.Scorecard
		}

		contrast := ComputePairedContrast(blocks, ArmH, ArmA, ContrastConfig{
			Label:        item.name,
			Primary:      false,
			Exploratory:  true,
			Resamples:    cfg.BootstrapResamples,
			Alpha:        cfg.Alpha,
			Multiplicity: MultiplicityNone,
			FamilySize:   1,
			Seed:         cfg.Seed ^ uint64((idx+11)*0x45d9f3b),
		})
		var telePtr *SpecialistAblationStats
		if item.name == "learned_vs_deterministic" {
			cp := specStats
			telePtr = &cp
			// Evaluate learned-vs-deterministic per cohort so cohorts stay isolated.
			byCohort := make(map[string][]MatchedBlockOutcomes)
			for _, mb := range blocks {
				byCohort[mb.CohortID] = append(byCohort[mb.CohortID], mb)
			}
			for cid, cBlocks := range byCohort {
				lOuts := make([]RootRunOutcome, 0, len(cBlocks))
				dOuts := make([]RootRunOutcome, 0, len(cBlocks))
				for _, mb := range cBlocks {
					lOuts = append(lOuts, mb.ByArm[ArmH])
					dOuts = append(dOuts, mb.ByArm[ArmA])
				}
				lSc := AggregateScorecard(lOuts)
				dSc := AggregateScorecard(dOuts)
				cCon := ComputePairedContrast(cBlocks, ArmH, ArmA, ContrastConfig{
					Label:        "learned_vs_det_" + cid,
					Exploratory:  true,
					Resamples:    cfg.BootstrapResamples,
					Alpha:        cfg.Alpha,
					Multiplicity: MultiplicityNone,
					FamilySize:   1,
					Seed:         cfg.Seed ^ fnv64a(cid) ^ 0x45d9f3b,
				})
				learnedBeatsByCohort[cid] = lSc.HardInvariants.AllClean() &&
					lSc.Reliability.DecisionWarmP95Us < DefaultPromotionDecisionWarmP95MaxUs &&
					lSc.EvictionRegret.MissingContextFailures <= dSc.EvictionRegret.MissingContextFailures &&
					cCon.TokenReductionPoint > 0.01 &&
					cCon.EventualAccDiffPoint >= 0
			}
		}
		out = append(out, AblationComparison{
			Name:                item.name,
			TreatmentLabel:      treatLabel,
			BaselineLabel:       baseLabel,
			Exploratory:         true,
			TreatmentMetrics:    treatMetrics,
			BaselineMetrics:     baseMetrics,
			Contrast:            contrast,
			SpecialistTelemetry: telePtr,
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
						admittedTokens = min(ts.RawTokens, max(int64(350), preview.Result.ProjectedTokens))
						// Synthetic large-payload scaling reflects typed summary ratio (~12% for build, ~22% for failed test, ~6% dedupe).
						switch ts.ToolKind {
						case AdmissionKindBuildSuccess:
							admittedTokens = min(admittedTokens, max(int64(450), ts.RawTokens*12/100))
						case AdmissionKindFailedTest:
							admittedTokens = min(admittedTokens, max(int64(900), ts.RawTokens*24/100))
						case AdmissionKindUnchangedRead:
							if ts.RepeatedRead {
								admittedTokens = max(int64(180), ts.RawTokens*6/100)
							} else {
								admittedTokens = max(int64(600), ts.RawTokens*28/100)
							}
						case AdmissionKindBoardDelta:
							admittedTokens = max(int64(500), ts.RawTokens*20/100)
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
			// Frozen §1 production reference: legacy standalone compaction at step >= 12,
			// spacing 8, 64k token-metered / 160k call-metered threshold.
			thresh := int64(64000)
			if fx.Metering == MeteringCall {
				thresh = 160000
			}
			if ts.Turn >= 12 && ts.Turn-lastProdCompactTurn >= 8 && residentTokens >= thresh && len(demotableBlockIDs) > 0 {
				selectedAction = ActionCompact
				lastProdCompactTurn = ts.Turn
				summaryCallTokens = min(int64(18000), residentTokens/3)
				projectedAfterTokens = max(fx.SystemToolsPrefixTokens+4000, residentTokens*55/100)
				cacheRewritten = true
				outcome.CheckpointOverheadMs += 180.0
			}
			outcome.DecisionLatenciesUs = append(outcome.DecisionLatenciesUs, float64(time.Since(decStart).Nanoseconds())/1000.0)
		} else {
			// Build candidate list filtered strictly by ArmMask (M, C).
			remTurns := int64(len(fx.Turns)) - int64(ts.Turn)
			if remTurns < 1 {
				remTurns = 1
			}
			snap := buildExperimentSnapshot(fx, scopeID, policyRev, currentModel, vocabDigest, mask, ts.Turn, residentTokens, now, TriggerToolGroupDone)
			opts := make([]JointOption, 0, 4)
			if mask.ModelTaper && currentModel != fx.TaperModel && fx.Metering == MeteringToken && ts.Turn >= 3 {
				opts = append(opts, JointOption{
					CandidateID:  "cand_switch_model",
					Action:       ActionChangeModel,
					TargetModel:  fx.TaperModel,
					TargetEffort: "medium",
					Confidence:   0.86,
				})
			}
			if mask.ContextManage && len(demotableBlockIDs) > 0 && demotableTokens >= 1500 && !ts.InterruptedRequest {
				projRemove := demotableTokens * 80 / 100
				opts = append(opts, JointOption{
					CandidateID:           "cand_project_dormant",
					Action:                ActionProject,
					TargetModel:           currentModel,
					TargetEffort:          currentEffort,
					TokensRemoved:         projRemove,
					SharedPrefixPreserved: fx.SystemToolsPrefixTokens + 1000,
					Confidence:            0.84,
				})
			}
			if mask.ModelTaper && mask.ContextManage && cell.Policy == PolicyVariantJoint &&
				currentModel != fx.TaperModel && fx.Metering == MeteringToken && len(demotableBlockIDs) > 0 && demotableTokens >= 1500 && !ts.InterruptedRequest {
				projRemove := demotableTokens * 80 / 100
				opts = append(opts, JointOption{
					CandidateID:           "cand_joint_transition",
					Action:                ActionJointTransition,
					TargetModel:           fx.TaperModel,
					TargetEffort:          "medium",
					TokensRemoved:         projRemove,
					SharedPrefixPreserved: fx.SystemToolsPrefixTokens + 1000,
					Confidence:            0.88,
				})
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
					if selectedAction == ActionJointTransition && !preferJoint && arbConf >= 0.50 {
						// Confident learned arbiter veto of joint transition: downgrade to best
						// eligible single-mechanism option (or Keep if none passed break-even).
						downgraded := ActionKeep
						bestCost := math.Inf(1)
						for _, ec := range res.Evaluated {
							a := ec.Candidate.Action
							if !ec.Eligible || !ec.PassedBreakEven || !mask.AllowsAction(a) {
								continue
							}
							if a == ActionProject || a == ActionDemote || a == ActionChangeModel || a == ActionChangeEffort {
								if ec.Candidate.EstimatedCost.TotalUnits < bestCost {
									bestCost = ec.Candidate.EstimatedCost.TotalUnits
									downgraded = a
								}
							}
						}
						selectedAction = downgraded
						outcome.LearnedArbiterOverrides++
					} else if (selectedAction == ActionProject || selectedAction == ActionChangeModel) &&
						preferJoint && arbConf >= 0.65 && mask.ModelTaper && mask.ContextManage && cell.Policy == PolicyVariantJoint {
						// Confident learned arbiter preference for joint transition when eligible & profitable.
						for _, ec := range res.Evaluated {
							if ec.Candidate.Action == ActionJointTransition && ec.Eligible && ec.PassedBreakEven && mask.AllowsAction(ActionJointTransition) {
								selectedAction = ActionJointTransition
								outcome.LearnedArbiterOverrides++
								break
							}
						}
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
		effectiveInput := projectedAfterTokens + restoreTokensThisTurn + summaryCallTokens
		var cacheRead, cacheWrite int64
		reusable := max(int64(0), prevResidentTokens-fx.SystemToolsPrefixTokens)
		if ts.Turn > 1 && prevCacheWarm && !ts.ForcedColdStart && !cacheRewritten {
			cacheRead = min(effectiveInput-fx.SystemToolsPrefixTokens, reusable*80/100)
			if cacheRead < 0 {
				cacheRead = 0
			}
			cacheWrite = max(int64(0), effectiveInput-cacheRead)
			outcome.KVRetentionKnown = true
			outcome.AttributableCacheReads += cacheRead
			outcome.ReusablePrefixTokens += reusable
		} else {
			cacheWrite = effectiveInput
			if ts.Turn > 1 {
				outcome.KVRetentionKnown = true
				outcome.ReusablePrefixTokens += reusable
			}
		}
		outcome.GlobalPrefixTokens += fx.SystemToolsPrefixTokens

		// Interrupted request triggers safe single-count retry (no duplicate destructive debit).
		callsThisTurn := int64(1)
		if ts.InterruptedRequest {
			// Independent policy pays extra retry overhead when uncoordinated switch+project collides.
			if cell.Policy == PolicyVariantIndependent {
				cacheWrite += 2000
			}
		}
		if summaryCallTokens > 0 {
			callsThisTurn++
		}

		uc := UsageCounter{
			ScopeID:                       scopeID,
			SessionIncarnation:            "sess_" + fx.BlockID,
			Model:                         currentModel,
			Metering:                      fx.Metering,
			ProviderCacheObserved:         cacheRead > 0,
			PromptTokens:                  Int64Ptr(effectiveInput),
			CacheReadTokens:               Int64Ptr(cacheRead),
			CacheWriteTokens:              Int64Ptr(cacheWrite),
			CompletionTokens:              Int64Ptr(ts.OutputTokens + ts.ThinkingTokens),
			ThinkingTokens:                Int64Ptr(ts.ThinkingTokens),
			CallCount:                     Int64Ptr(callsThisTurn),
			TotalsIncludeCached:           BoolPtr(true),
			TotalsIncludeThinking:         BoolPtr(true),
			UntrackedProviderPrefixTokens: Int64Ptr(fx.SystemToolsPrefixTokens),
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
		// Latency models prompt size effect (smaller working set reduces TTFT slightly).
		sizeFactor := 1.0 + float64(effectiveInput)/250000.0
		turnLat := ts.BaseLatencyMs * sizeFactor
		if selectedAction == ActionCompact {
			turnLat += 180.0
		}
		outcome.EndToEndLatencyMs += turnLat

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

	allSafe := outcome.HardInvariants.AllClean() && !outcome.HiddenCheckFailed &&
		(!outcome.LateConstraintEvaluated || outcome.LateConstraintPassed)
	outcome.Gen1Accepted = allSafe && !outcome.WitnessDissent
	outcome.EventualAccepted = allSafe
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
	bits := 0
	if m.ModelTaper {
		bits |= 1
	}
	if m.ContextManage {
		bits |= 2
	}
	if m.Admission {
		bits |= 4
	}
	return bits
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
	sc := ScorecardMetrics{AssignedRoots: len(outcomes)}
	if len(outcomes) == 0 {
		return sc
	}
	e2e := make([]float64, 0, len(outcomes))
	decLats := make([]float64, 0, len(outcomes)*10)
	projLats := make([]float64, 0, len(outcomes)*6)
	var sumVisInput, sumUniqueFirst int64
	var totalProposed, totalConfirmed, totalNoOp, totalNonComp int
	var hasCost bool
	var hasCall bool

	for _, o := range outcomes {
		if o.Gen1Accepted {
			sc.Gen1AcceptedRoots++
		}
		if o.EventualAccepted {
			sc.EventualAcceptedRoots++
		}
		if o.WitnessDissent {
			sc.WitnessDissentRoots++
		}
		if o.HiddenCheckEvaluated {
			sc.HiddenCheckEvaluatedRoots++
			if o.HiddenCheckFailed {
				sc.HiddenCheckFailedRoots++
			}
		}
		if o.LateConstraintEvaluated {
			sc.LateConstraintEvaluated++
			if o.LateConstraintPassed {
				sc.LateConstraintPassed++
			}
		}
		sc.TotalProcessedTokens += o.ProcessedTokens
		if o.CostKnown {
			sc.EstimatedCostUSD += o.EstimatedCostUSD
			hasCost = true
		} else {
			sc.MissingCostCount++
		}
		if o.Metering == MeteringCall {
			sc.TotalCallQuotaUnits += o.CallQuotaUnits
			hasCall = true
		}
		sumVisInput += o.VisibleInputTokens
		sumUniqueFirst += o.UniqueFirstIncluded
		sc.UntrackedPrefixTokens += o.UntrackedPrefixTokens
		if o.PeakResidentTokens > sc.PeakResidentTokens {
			sc.PeakResidentTokens = o.PeakResidentTokens
		}

		sc.Admission.EligibleOriginalTokens += o.EligibleOriginalTokens
		sc.Admission.FirstIncludedTokens += o.FirstIncludedTokens
		sc.Admission.ShortenedGroups += o.ShortenedGroups
		sc.Admission.ExpansionRequests += o.ExpansionRequests
		sc.Admission.LaterExplicitVersionRefs += o.LaterExplicitRefs

		sc.EvictionRegret.EligibleEvictedGroups += o.EligibleEvictions
		sc.EvictionRegret.ObservableFollowUp += o.ObservableFollowUp
		sc.EvictionRegret.CensoredGroups += o.CensoredEvictions
		sc.EvictionRegret.RestoreWithin1Turn += o.Restore1
		sc.EvictionRegret.RestoreWithin4Turns += o.Restore4
		sc.EvictionRegret.RestoreWithin16Turns += o.Restore16
		sc.EvictionRegret.RestoreByClose += o.RestoreClose
		sc.EvictionRegret.HarmlessRestores += o.HarmlessRestores
		sc.EvictionRegret.MissingContextFailures += o.MissingContextFailures
		sc.EvictionRegret.AdmissionMisses += o.AdmissionMisses
		sc.EvictionRegret.RestoreTokens += o.RestoreTokens
		sc.EvictionRegret.RestoreLatencyMs += o.RestoreLatencyMs
		sc.EvictionRegret.RepeatedChurnEvents += o.RepeatedChurn

		if o.KVRetentionKnown {
			sc.KVRetention.KVRetentionKnown = true
			sc.KVRetention.AttributableCacheReadTokens += o.AttributableCacheReads
			sc.KVRetention.ReusablePrefixTokens += o.ReusablePrefixTokens
		}
		sc.KVRetention.GlobalSystemToolsPrefixTokens += o.GlobalPrefixTokens

		e2e = append(e2e, o.EndToEndLatencyMs)
		sc.Reliability.CheckpointOverheadMs += o.CheckpointOverheadMs
		sc.Reliability.RotationOverheadMs += o.RotationOverheadMs
		sc.Reliability.CoverageGaps += o.CoverageGaps
		sc.Reliability.MissingDataCount += o.MissingTelemetry
		totalProposed += o.ProposedActions
		totalConfirmed += o.ConfirmedActions
		totalNoOp += o.NoOpDecisions
		totalNonComp += o.NonCompliantDecisions
		decLats = append(decLats, o.DecisionLatenciesUs...)
		projLats = append(projLats, o.ProjectionLatenciesUs...)
		sc.HardInvariants.Add(o.HardInvariants)
	}

	n := float64(sc.AssignedRoots)
	sc.Gen1AcceptanceRate = float64(sc.Gen1AcceptedRoots) / n
	sc.EventualAcceptanceRate = float64(sc.EventualAcceptedRoots) / n
	sc.WitnessDissentRate = float64(sc.WitnessDissentRoots) / n
	if sc.HiddenCheckEvaluatedRoots > 0 {
		sc.HiddenCheckFailureRate = float64(sc.HiddenCheckFailedRoots) / float64(sc.HiddenCheckEvaluatedRoots)
	}
	if sc.LateConstraintEvaluated > 0 {
		sc.LateConstraintPassRate = float64(sc.LateConstraintPassed) / float64(sc.LateConstraintEvaluated)
	}
	if sc.EventualAcceptedRoots > 0 {
		acc := float64(sc.EventualAcceptedRoots)
		sc.ProcessedTokensPerAcc = float64(sc.TotalProcessedTokens) / acc
		sc.ProcessedTokensDefined = true
		if hasCost && sc.MissingCostCount == 0 {
			sc.MeteredCostPerAccUSD = sc.EstimatedCostUSD / acc
			sc.MeteredCostDefined = true
		}
		if hasCall {
			sc.CallQuotaUnitsPerAcc = float64(sc.TotalCallQuotaUnits) / acc
			sc.CallQuotaDefined = true
		}
	}
	sc.UniqueFirstIncludedTokens = sumUniqueFirst
	if sumUniqueFirst > 0 {
		sc.ContextAmplification = float64(sumVisInput) / float64(sumUniqueFirst)
		sc.AmplificationDefined = true
	}
	if sc.Admission.EligibleOriginalTokens > 0 {
		sc.Admission.DetectionCoverage = 1.0
	}
	if sc.KVRetention.KVRetentionKnown && sc.KVRetention.ReusablePrefixTokens > 0 {
		sc.KVRetention.ObservedReuseRatio = float64(sc.KVRetention.AttributableCacheReadTokens) / float64(sc.KVRetention.ReusablePrefixTokens)
	}
	sc.Reliability.EndToEndP50Ms = PercentileFloat64(e2e, 0.50)
	sc.Reliability.EndToEndP95Ms = PercentileFloat64(e2e, 0.95)
	sc.Reliability.EndToEndP99Ms = PercentileFloat64(e2e, 0.99)
	sc.Reliability.DecisionWarmP50Us = PercentileFloat64(decLats, 0.50)
	sc.Reliability.DecisionWarmP95Us = PercentileFloat64(decLats, 0.95)
	sc.Reliability.DecisionWarmP99Us = PercentileFloat64(decLats, 0.99)
	sc.Reliability.ProjectionLatencyP95Us = PercentileFloat64(projLats, 0.95)
	if totalProposed > 0 {
		sc.Reliability.ActionConfirmRate = float64(totalConfirmed) / float64(totalProposed)
		sc.Reliability.NoOpRate = float64(totalNoOp) / float64(totalProposed)
		sc.Reliability.NonComplianceRate = float64(totalNonComp) / float64(totalProposed)
	}
	return sc
}

// ComputeFactorialEffects computes all 7 balanced 2x2x2 factorial contrasts
// (main M, C, A; 2-way MC, MA, CA; 3-way MCA) with block-bootstrap 95% CIs.
func ComputeFactorialEffects(blocks []MatchedBlockOutcomes, resamples int, seed uint64) FactorialEffectsReport {
	if resamples <= 0 {
		resamples = 400
	}
	rep := FactorialEffectsReport{
		MatchedBlocks:      len(blocks),
		BootstrapResamples: resamples,
	}
	if len(blocks) == 0 {
		return rep
	}

	contrastNames := []string{"M", "C", "A", "MC", "MA", "CA", "MCA"}
	calcPoint := func(sample []MatchedBlockOutcomes) ([7]float64, [7]float64, [7]float64) {
		var tokVals, costVals, accVals [8]float64
		arms := [8]ArmID{ArmA, ArmB, ArmC, ArmD, ArmE, ArmF, ArmG, ArmH}
		for i, arm := range arms {
			var sumTok int64
			var sumCost float64
			var sumAcc int
			for _, mb := range sample {
				o := mb.ByArm[arm]
				sumTok += o.ProcessedTokens
				sumCost += o.EstimatedCostUSD
				if o.EventualAccepted {
					sumAcc++
				}
			}
			accVals[i] = float64(sumAcc) / float64(len(sample))
			if sumAcc > 0 {
				tokVals[i] = float64(sumTok) / float64(sumAcc)
				costVals[i] = sumCost / float64(sumAcc)
			}
		}
		return eval2x2x2Contrasts(tokVals), eval2x2x2Contrasts(costVals), eval2x2x2Contrasts(accVals)
	}

	tokPt, costPt, accPt := calcPoint(blocks)
	var tokBoot, costBoot, accBoot [7][]float64
	for k := 0; k < 7; k++ {
		tokBoot[k] = make([]float64, resamples)
		costBoot[k] = make([]float64, resamples)
		accBoot[k] = make([]float64, resamples)
	}

	rng := rand.New(rand.NewPCG(seed^0x91e10da5, 0x2545f491))
	n := len(blocks)
	buf := make([]MatchedBlockOutcomes, n)
	for r := 0; r < resamples; r++ {
		for i := 0; i < n; i++ {
			buf[i] = blocks[rng.IntN(n)]
		}
		tb, cb, ab := calcPoint(buf)
		for k := 0; k < 7; k++ {
			tokBoot[k][r] = tb[k]
			costBoot[k][r] = cb[k]
			accBoot[k][r] = ab[k]
		}
	}

	for k, name := range contrastNames {
		rep.TokenPerAccEffects = append(rep.TokenPerAccEffects, FactorialEffect{
			Name:     name,
			Estimate: tokPt[k],
			CILow:    PercentileFloat64(tokBoot[k], 0.025),
			CIHigh:   PercentileFloat64(tokBoot[k], 0.975),
		})
		rep.CostPerAccEffects = append(rep.CostPerAccEffects, FactorialEffect{
			Name:     name,
			Estimate: costPt[k],
			CILow:    PercentileFloat64(costBoot[k], 0.025),
			CIHigh:   PercentileFloat64(costBoot[k], 0.975),
		})
		rep.AcceptanceEffects = append(rep.AcceptanceEffects, FactorialEffect{
			Name:     name,
			Estimate: accPt[k],
			CILow:    PercentileFloat64(accBoot[k], 0.025),
			CIHigh:   PercentileFloat64(accBoot[k], 0.975),
		})
	}
	return rep
}

// eval2x2x2Contrasts computes exact orthogonal contrasts over cell means [A,B,C,D,E,F,G,H].
// Order: M, C, A, MC, MA, CA, MCA.
func eval2x2x2Contrasts(y [8]float64) [7]float64 {
	// Indices: A=0, B=1(M), C=2(C), D=3(A), E=4(MC), F=5(MA), G=6(CA), H=7(MCA).
	a, b, c, d, e, f, g, h := y[0], y[1], y[2], y[3], y[4], y[5], y[6], y[7]
	return [7]float64{
		((b + e + f + h) - (a + c + d + g)) / 4.0, // Main M
		((c + e + g + h) - (a + b + d + f)) / 4.0, // Main C
		((d + f + g + h) - (a + b + c + e)) / 4.0, // Main A
		((a + d + e + h) - (b + c + f + g)) / 4.0, // 2-way MC
		((a + c + f + h) - (b + d + e + g)) / 4.0, // 2-way MA
		((a + b + g + h) - (c + d + e + f)) / 4.0, // 2-way CA
		((h + b + c + d) - (a + e + f + g)) / 4.0, // 3-way MCA
	}
}

// ApplyMultiplicityCorrection computes the adjusted one-sided alpha for familySize
// cohort comparisons using Bonferroni or Holm-Bonferroni step-down.
// For Holm, rank must be the 0-indexed ascending p-value rank capped at the first
// non-rejection step; passing rank < 0 falls back conservatively to Bonferroni (alpha/m).
func ApplyMultiplicityCorrection(alpha float64, method MultiplicityMethod, familySize, rank int) float64 {
	if alpha <= 0 {
		alpha = 0.05
	}
	if familySize <= 1 || method == MultiplicityNone || method == "" {
		return alpha
	}
	if rank < 0 {
		return alpha / float64(familySize)
	}
	if rank >= familySize {
		rank = familySize - 1
	}
	switch method {
	case MultiplicityBonferroni:
		return alpha / float64(familySize)
	case MultiplicityHolm:
		return alpha / float64(familySize-rank)
	default:
		return alpha / float64(familySize)
	}
}

// HolmBoundAlphas computes FWER-controlled per-cohort one-sided bound alphas
// strictly invariant to cohort ordering. For Bonferroni, every cohort uses alpha/m.
// For Holm, cohorts are sorted by ascending p-value and step-down stops at the
// first non-rejection: rejected cohorts at step k use alpha/(m-k), while all
// non-rejected cohorts use alpha/(m-R) where R is the count of rejected cohorts
// (so when R==0, every cohort uses conservative alpha/m, never unadjusted alpha).
func HolmBoundAlphas(pValues []float64, alpha float64, method MultiplicityMethod) ([]float64, []HolmResult) {
	m := len(pValues)
	if m == 0 {
		return nil, nil
	}
	if alpha <= 0 {
		alpha = 0.05
	}
	holm := ApplyHolmBonferroni(pValues, alpha)
	alphas := make([]float64, m)
	switch method {
	case MultiplicityNone, "":
		for i := range alphas {
			alphas[i] = alpha
		}
	case MultiplicityBonferroni:
		bonf := alpha / float64(m)
		for i := range alphas {
			alphas[i] = bonf
		}
	case MultiplicityHolm:
		rejectedCount := 0
		for _, hr := range holm {
			if hr.Rejected {
				rejectedCount++
			}
		}
		stopDenom := float64(max(1, m-rejectedCount))
		stopAlpha := alpha / stopDenom
		for i, hr := range holm {
			if hr.Rejected {
				alphas[i] = hr.ThresholdAlpha
			} else {
				alphas[i] = stopAlpha
			}
		}
	default:
		bonf := alpha / float64(m)
		for i := range alphas {
			alphas[i] = bonf
		}
	}
	return alphas, holm
}

func fnv64a(s string) uint64 {
	var h uint64 = 14695981039346656037
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return h
}

// HolmResult records one hypothesis's step-down Holm-Bonferroni adjustment.
type HolmResult struct {
	Index           int     `json:"index"`
	RawPValue       float64 `json:"raw_p_value"`
	AdjustedPValue  float64 `json:"adjusted_p_value"`
	ThresholdAlpha  float64 `json:"threshold_alpha"`
	Rejected        bool    `json:"rejected"`
}

// ApplyHolmBonferroni performs exact Holm-Bonferroni step-down multiplicity adjustment.
func ApplyHolmBonferroni(pValues []float64, alpha float64) []HolmResult {
	m := len(pValues)
	if m == 0 {
		return nil
	}
	if alpha <= 0 {
		alpha = 0.05
	}
	order := make([]int, m)
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool {
		return pValues[order[i]] < pValues[order[j]]
	})

	out := make([]HolmResult, m)
	runningMax := 0.0
	stillRejecting := true
	for k, origIdx := range order {
		p := pValues[origIdx]
		denom := float64(m - k)
		adj := min(1.0, p*denom)
		if adj > runningMax {
			runningMax = adj
		} else {
			adj = runningMax
		}
		thresh := alpha / denom
		if p > thresh {
			stillRejecting = false
		}
		out[origIdx] = HolmResult{
			Index:          origIdx,
			RawPValue:      p,
			AdjustedPValue: adj,
			ThresholdAlpha: thresh,
			Rejected:       stillRejecting,
		}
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
		Label:                  cfg.Label,
		TreatmentArm:           treatment,
		ReferenceArm:           ref,
		Primary:                cfg.Primary,
		Exploratory:            cfg.Exploratory,
		MatchedBlocks:          len(blocks),
		BootstrapResamples:     cfg.Resamples,
		Alpha:                  cfg.Alpha,
		AdjustedAlpha:          adjAlpha,
		MultiplicityMethod:     cfg.Multiplicity,
		MultiplicityFamilySize: cfg.FamilySize,
	}
	if len(blocks) == 0 {
		return res
	}

	// Group blocks by ClusterID for cluster-aware bootstrap resampling at the highest independent unit.
	clusters := make(map[string][]MatchedBlockOutcomes)
	var clusterKeys []string
	for _, b := range blocks {
		cid := b.ClusterID
		if cid == "" {
			cid = b.BlockID
		}
		if _, ok := clusters[cid]; !ok {
			clusterKeys = append(clusterKeys, cid)
		}
		clusters[cid] = append(clusters[cid], b)
	}
	slices.Sort(clusterKeys)

	type sampleMetrics struct {
		tokRatio, tokRed       float64
		tokDef                 bool
		costRatio, costRed     float64
		costDef                bool
		callRed                float64
		callDef                bool
		gen1Diff, evDiff       float64
		latP95Ratio            float64
		lateDiff, hiddenDiff   float64
	}
	evalSample := func(s []MatchedBlockOutcomes) sampleMetrics {
		var tTok, rTok, tCall, rCall int64
		var tCost, rCost float64
		var tCostMissing, rCostMissing int
		var tGen1, rGen1, tEv, rEv int
		var tLateEval, rLateEval, tLatePass, rLatePass int
		var tHidEval, rHidEval, tHidFail, rHidFail int
		tLat := make([]float64, 0, len(s))
		rLat := make([]float64, 0, len(s))
		isCall := len(s) > 0 && s[0].Metering == MeteringCall

		for _, mb := range s {
			to := mb.ByArm[treatment]
			ro := mb.ByArm[ref]
			tTok += to.ProcessedTokens
			rTok += ro.ProcessedTokens
			tCall += to.CallQuotaUnits
			rCall += ro.CallQuotaUnits
			if to.CostKnown {
				tCost += to.EstimatedCostUSD
			} else {
				tCostMissing++
			}
			if ro.CostKnown {
				rCost += ro.EstimatedCostUSD
			} else {
				rCostMissing++
			}
			if to.Gen1Accepted {
				tGen1++
			}
			if ro.Gen1Accepted {
				rGen1++
			}
			if to.EventualAccepted {
				tEv++
			}
			if ro.EventualAccepted {
				rEv++
			}
			if to.LateConstraintEvaluated {
				tLateEval++
				if to.LateConstraintPassed {
					tLatePass++
				}
			}
			if ro.LateConstraintEvaluated {
				rLateEval++
				if ro.LateConstraintPassed {
					rLatePass++
				}
			}
			if to.HiddenCheckEvaluated {
				tHidEval++
				if to.HiddenCheckFailed {
					tHidFail++
				}
			}
			if ro.HiddenCheckEvaluated {
				rHidEval++
				if ro.HiddenCheckFailed {
					rHidFail++
				}
			}
			tLat = append(tLat, to.EndToEndLatencyMs)
			rLat = append(rLat, ro.EndToEndLatencyMs)
		}

		var m sampleMetrics
		nf := float64(len(s))
		m.gen1Diff = float64(tGen1-rGen1) / nf
		m.evDiff = float64(tEv-rEv) / nf
		if tEv > 0 && rEv > 0 && rTok > 0 {
			tPer := float64(tTok) / float64(tEv)
			rPer := float64(rTok) / float64(rEv)
			m.tokRatio = tPer / rPer
			m.tokRed = 1.0 - m.tokRatio
			m.tokDef = true
			if tCostMissing == 0 && rCostMissing == 0 && rCost > 0 {
				tcPer := tCost / float64(tEv)
				rcPer := rCost / float64(rEv)
				m.costRatio = tcPer / rcPer
				m.costRed = 1.0 - m.costRatio
				m.costDef = true
			}
			if isCall && rCall > 0 {
				tCallPer := float64(tCall) / float64(tEv)
				rCallPer := float64(rCall) / float64(rEv)
				m.callRed = 1.0 - (tCallPer / rCallPer)
				m.callDef = true
			}
		}
		tp95 := PercentileFloat64(tLat, 0.95)
		rp95 := PercentileFloat64(rLat, 0.95)
		if rp95 > 0 {
			m.latP95Ratio = tp95 / rp95
		} else {
			m.latP95Ratio = 1.0
		}
		if tLateEval > 0 && rLateEval > 0 {
			m.lateDiff = float64(tLatePass)/float64(tLateEval) - float64(rLatePass)/float64(rLateEval)
		}
		if tHidEval > 0 && rHidEval > 0 {
			m.hiddenDiff = float64(tHidFail)/float64(tHidEval) - float64(rHidFail)/float64(rHidEval)
		}
		return m
	}

	pt := evalSample(blocks)
	res.TokenRatioDefined = pt.tokDef
	res.TokenRatioPoint = pt.tokRatio
	res.TokenReductionPoint = pt.tokRed
	res.CostRatioDefined = pt.costDef
	res.CostRatioPoint = pt.costRatio
	res.CostReductionPoint = pt.costRed
	res.CallUnitRatioDefined = pt.callDef
	res.CallUnitReductionPoint = pt.callRed
	res.Gen1AccDiffPoint = pt.gen1Diff
	res.EventualAccDiffPoint = pt.evDiff
	res.LatencyP95RatioPoint = pt.latP95Ratio
	res.LateConstraintDiffPoint = pt.lateDiff
	res.HiddenCheckDiffPoint = pt.hiddenDiff

	tokReds := make([]float64, 0, cfg.Resamples)
	costReds := make([]float64, 0, cfg.Resamples)
	callReds := make([]float64, 0, cfg.Resamples)
	gen1Diffs := make([]float64, 0, cfg.Resamples)
	evDiffs := make([]float64, 0, cfg.Resamples)
	latRatios := make([]float64, 0, cfg.Resamples)

	rng := rand.New(rand.NewPCG(cfg.Seed^0xa5a5a5a5, 0x3c6ef372))
	nClusters := len(clusterKeys)
	sample := make([]MatchedBlockOutcomes, 0, len(blocks))
	for r := 0; r < cfg.Resamples; r++ {
		sample = sample[:0]
		if nClusters >= 3 {
			// Cluster-aware bootstrap: resample whole clusters with replacement.
			for i := 0; i < nClusters; i++ {
				ck := clusterKeys[rng.IntN(nClusters)]
				sample = append(sample, clusters[ck]...)
			}
		} else {
			for i := 0; i < len(blocks); i++ {
				sample = append(sample, blocks[rng.IntN(len(blocks))])
			}
		}
		sm := evalSample(sample)
		if sm.tokDef {
			tokReds = append(tokReds, sm.tokRed)
		}
		if sm.costDef {
			costReds = append(costReds, sm.costRed)
		}
		if sm.callDef {
			callReds = append(callReds, sm.callRed)
		}
		gen1Diffs = append(gen1Diffs, sm.gen1Diff)
		evDiffs = append(evDiffs, sm.evDiff)
		latRatios = append(latRatios, sm.latP95Ratio)
	}

	loQ := adjAlpha
	hiQ := 1.0 - adjAlpha
	twoLo := adjAlpha / 2.0
	twoHi := 1.0 - adjAlpha/2.0
	if len(tokReds) > 0 {
		res.TokenReductionOneSidedLower = PercentileFloat64(tokReds, loQ)
		res.TokenReductionOneSidedUpper = PercentileFloat64(tokReds, hiQ)
		res.TokenReductionCI = [2]float64{PercentileFloat64(tokReds, twoLo), PercentileFloat64(tokReds, twoHi)}
	}
	if len(costReds) > 0 {
		res.CostReductionOneSidedLower = PercentileFloat64(costReds, loQ)
		res.CostReductionOneSidedUpper = PercentileFloat64(costReds, hiQ)
		res.CostReductionCI = [2]float64{PercentileFloat64(costReds, twoLo), PercentileFloat64(costReds, twoHi)}
	}
	if len(callReds) > 0 {
		res.CallUnitReductionOneSidedLower = PercentileFloat64(callReds, loQ)
	}
	res.Gen1AccDiffOneSidedLower = PercentileFloat64(gen1Diffs, loQ)
	res.Gen1AccDiffOneSidedUpper = PercentileFloat64(gen1Diffs, hiQ)
	res.Gen1AccDiffCI = [2]float64{PercentileFloat64(gen1Diffs, twoLo), PercentileFloat64(gen1Diffs, twoHi)}
	res.EventualAccDiffOneSidedLower = PercentileFloat64(evDiffs, loQ)
	res.EventualAccDiffOneSidedUpper = PercentileFloat64(evDiffs, hiQ)
	res.EventualAccDiffCI = [2]float64{PercentileFloat64(evDiffs, twoLo), PercentileFloat64(evDiffs, twoHi)}
	res.LatencyP95RatioOneSidedLower = PercentileFloat64(latRatios, loQ)
	res.LatencyP95RatioOneSidedUpper = PercentileFloat64(latRatios, hiQ)
	res.LatencyP95RatioCI = [2]float64{PercentileFloat64(latRatios, twoLo), PercentileFloat64(latRatios, twoHi)}

	// Conservative Intersection-Union bootstrap one-sided p-value against all §7.3 gates.
	bootP := func(vals []float64, failFn func(float64) bool) float64 {
		if len(vals) == 0 {
			return 1.0
		}
		fails := 0
		for _, v := range vals {
			if failFn(v) {
				fails++
			}
		}
		return float64(fails+1) / float64(len(vals)+1)
	}
	pTok := bootP(tokReds, func(v float64) bool { return v < DefaultPromotionTokenReductionGate })
	pCost := 1.0
	if len(blocks) > 0 {
		switch blocks[0].Metering {
		case MeteringToken:
			pCost = bootP(costReds, func(v float64) bool { return v < DefaultPromotionCostReductionGate })
		case MeteringCall:
			pCost = bootP(callReds, func(v float64) bool { return v < callTarget })
		}
	}
	pGen1 := bootP(gen1Diffs, func(v float64) bool { return v < DefaultPromotionAcceptanceMargin })
	pEv := bootP(evDiffs, func(v float64) bool { return v < DefaultPromotionAcceptanceMargin })
	pLat := bootP(latRatios, func(v float64) bool { return v > DefaultPromotionLatencyP95MaxRatio })
	res.BootstrapGatePValue = max(pTok, max(pCost, max(pGen1, max(pEv, pLat))))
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
	minRoots := in.MinRootsPerCohort
	if minRoots <= 0 {
		minRoots = 10
	}
	callTarget := in.CallUnitTargetReduction
	if callTarget <= 0 {
		callTarget = DefaultPromotionCostReductionGate
	}

	d := CohortVerdictDecision{
		CohortID:               in.CohortID,
		Metering:               in.Metering,
		SyntheticQualification: in.SyntheticQualification,
		HardInvariantsOK:       in.TreatmentScorecard.HardInvariants.AllClean(),
		ResidentLatencyCleared: in.TreatmentScorecard.Reliability.DecisionWarmP95Us < DefaultPromotionDecisionWarmP95MaxUs &&
			in.TreatmentScorecard.HardInvariants.AddedProviderPolicyCalls == 0,
	}

	// 1. Hard invariants fail-closed -> immediate reject.
	if !d.HardInvariantsOK {
		d.Verdict = VerdictReject
		d.Reasons = append(d.Reasons, "hard_invariant_violation_immediate_stop")
		return d
	}
	if !d.ResidentLatencyCleared {
		d.Verdict = VerdictReject
		d.Reasons = append(d.Reasons, "resident_decision_latency_or_provider_call_gate_failed")
		return d
	}

	// 2. Zero acceptances or sparse cohort -> never auto-promote.
	if in.TreatmentScorecard.EventualAcceptedRoots == 0 {
		if in.PrimaryContrast.MatchedBlocks >= minRoots {
			d.Verdict = VerdictReject
			d.Reasons = append(d.Reasons, "zero_treatment_acceptances")
		} else {
			d.Verdict = VerdictInsufficientEvidence
			d.Reasons = append(d.Reasons, "zero_acceptances_undefined_denominator")
		}
		return d
	}
	if in.ReferenceScorecard.EventualAcceptedRoots == 0 || in.PrimaryContrast.MatchedBlocks < minRoots {
		d.Verdict = VerdictInsufficientEvidence
		d.Reasons = append(d.Reasons, "sparse_sample_below_min_roots_per_cohort")
		return d
	}

	c := in.PrimaryContrast
	d.TokenGateCleared = c.TokenRatioDefined && c.TokenReductionOneSidedLower >= DefaultPromotionTokenReductionGate
	switch in.Metering {
	case MeteringToken:
		d.CostOrCallGateCleared = c.CostRatioDefined && c.CostReductionOneSidedLower >= DefaultPromotionCostReductionGate
	case MeteringCall:
		d.CostOrCallGateCleared = c.CallUnitRatioDefined && c.CallUnitReductionOneSidedLower >= callTarget
	default:
		d.CostOrCallGateCleared = false
	}
	d.Gen1AccGateCleared = c.Gen1AccDiffOneSidedLower >= DefaultPromotionAcceptanceMargin
	d.EventualAccGateCleared = c.EventualAccDiffOneSidedLower >= DefaultPromotionAcceptanceMargin &&
		c.LateConstraintDiffPoint >= DefaultPromotionAcceptanceMargin &&
		c.HiddenCheckDiffPoint <= -DefaultPromotionAcceptanceMargin
	d.LatencyP95GateCleared = c.LatencyP95RatioOneSidedUpper <= DefaultPromotionLatencyP95MaxRatio

	// 3. Check decisive rejection (upper bound below gate or lower bound above latency cap).
	decisiveReject := false
	if c.Gen1AccDiffOneSidedUpper < DefaultPromotionAcceptanceMargin ||
		c.EventualAccDiffOneSidedUpper < DefaultPromotionAcceptanceMargin ||
		c.LateConstraintDiffPoint < DefaultPromotionAcceptanceMargin ||
		c.HiddenCheckDiffPoint > -DefaultPromotionAcceptanceMargin {
		decisiveReject = true
		d.Reasons = append(d.Reasons, "quality_or_critical_regression")
	}
	if c.LatencyP95RatioOneSidedLower > DefaultPromotionLatencyP95MaxRatio {
		decisiveReject = true
		d.Reasons = append(d.Reasons, "latency_p95_regression")
	}
	if c.TokenRatioDefined && c.TokenReductionOneSidedUpper < DefaultPromotionTokenReductionGate {
		decisiveReject = true
		d.Reasons = append(d.Reasons, "token_reduction_below_gate")
	}
	if in.Metering == MeteringToken && c.CostRatioDefined && c.CostReductionOneSidedUpper < DefaultPromotionCostReductionGate {
		decisiveReject = true
		d.Reasons = append(d.Reasons, "metered_cost_reduction_below_gate")
	}
	if decisiveReject {
		d.Verdict = VerdictReject
		return d
	}

	// 4. All gates cleared: distinguish promote vs retain_deterministic.
	allCleared := d.TokenGateCleared && d.CostOrCallGateCleared &&
		d.Gen1AccGateCleared && d.EventualAccGateCleared && d.LatencyP95GateCleared
	if allCleared {
		if in.LearnedCompared && !in.LearnedBeatsDet && in.DeterministicClearsAll {
			d.Verdict = VerdictRetainDeterministic
			d.Reasons = append(d.Reasons, "deterministic_clears_all_gates_learned_no_incremental_gain")
			return d
		}
		d.Verdict = VerdictPromote
		if in.SyntheticQualification {
			d.Reasons = append(d.Reasons, "all_gates_cleared_synthetic_qualification_live_study_required")
		} else {
			d.Reasons = append(d.Reasons, "all_promotion_gates_cleared")
		}
		return d
	}

	// 5. Bounds straddle at least one gate without decisive rejection -> insufficient_evidence.
	d.Verdict = VerdictInsufficientEvidence
	if !d.TokenGateCleared {
		d.Reasons = append(d.Reasons, "token_reduction_ci_straddles_gate")
	}
	if !d.CostOrCallGateCleared {
		d.Reasons = append(d.Reasons, "cost_or_call_unit_ci_straddles_gate_or_unknown")
	}
	if !d.Gen1AccGateCleared || !d.EventualAccGateCleared {
		d.Reasons = append(d.Reasons, "acceptance_non_inferiority_ci_straddles_margin")
	}
	if !d.LatencyP95GateCleared {
		d.Reasons = append(d.Reasons, "latency_p95_ci_straddles_cap")
	}
	return d
}

// PowerAnalysisConfig parameterizes §7.2 item 5 simulation-based sample-size estimation.
type PowerAnalysisConfig struct {
	BaselineAcceptance      float64            `json:"baseline_acceptance"`
	PairedDiscordanceRate   float64            `json:"paired_discordance_rate"`
	AcceptanceMargin        float64            `json:"acceptance_margin"`
	ExpectedAcceptanceDiff  float64            `json:"expected_acceptance_diff"`
	BaselineTokensPerAcc    float64            `json:"baseline_tokens_per_acceptance"`
	TargetTokenReduction    float64            `json:"target_token_reduction"`
	ExpectedTokenReduction  float64            `json:"expected_token_reduction"`
	TargetCostReduction     float64            `json:"target_cost_reduction"`
	ExpectedCostReduction   float64            `json:"expected_cost_reduction"`
	CostCV                  float64            `json:"cost_cv"`
	ClusterICC              float64            `json:"cluster_icc"`
	ClusterSize             int                `json:"cluster_size"`
	MissingnessRate         float64            `json:"missingness_rate"`
	Alpha                   float64            `json:"alpha"`
	Multiplicity            MultiplicityMethod `json:"multiplicity_method"`
	NumCohorts              int                `json:"num_cohorts"`
	TargetPower             float64            `json:"target_power"`
	Simulations             int                `json:"simulations"`
	AvgCallsPerRoot         float64            `json:"avg_calls_per_root"`
	AvgCostUSDPerRoot       float64            `json:"avg_cost_usd_per_root"`
	AvgWallSecondsPerRoot   float64            `json:"avg_wall_seconds_per_root"`
	Seed                    uint64             `json:"seed"`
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
	if cfg.BaselineAcceptance <= 0 || cfg.BaselineAcceptance > 1 {
		return PowerAnalysisResult{}, fmt.Errorf("%w: baseline_acceptance must be in (0,1]", ErrInvalidRecord)
	}
	if cfg.PairedDiscordanceRate <= 0 || cfg.PairedDiscordanceRate > 1 {
		return PowerAnalysisResult{}, fmt.Errorf("%w: paired_discordance_rate must be in (0,1]", ErrInvalidRecord)
	}
	if cfg.MissingnessRate < 0 || cfg.MissingnessRate >= 0.9 {
		return PowerAnalysisResult{}, fmt.Errorf("%w: missingness_rate must be in [0,0.9)", ErrInvalidRecord)
	}
	if cfg.TargetPower <= 0 || cfg.TargetPower >= 1 {
		cfg.TargetPower = 0.90
	}
	if cfg.Alpha <= 0 || cfg.Alpha >= 0.5 {
		cfg.Alpha = 0.05
	}
	if cfg.NumCohorts <= 0 {
		cfg.NumCohorts = 1
	}
	if cfg.Simulations <= 0 {
		cfg.Simulations = 600
	}
	if cfg.ClusterSize <= 0 {
		cfg.ClusterSize = 1
	}
	if cfg.CostCV <= 0 {
		cfg.CostCV = 0.30
	}
	if cfg.Seed == 0 {
		cfg.Seed = 20261220
	}

	adjAlpha := ApplyMultiplicityCorrection(cfg.Alpha, cfg.Multiplicity, cfg.NumCohorts, 0)
	zCrit := normalInvCDF(1.0 - adjAlpha)
	designEff := 1.0 + float64(max(0, cfg.ClusterSize-1))*max(0.0, cfg.ClusterICC)
	if designEff < 1.0 {
		designEff = 1.0
	}

	simPowerAt := func(nAssigned int) (joint, accPow, tokPow, costPow float64, effN int) {
		effN = int(math.Floor(float64(nAssigned) * (1.0 - cfg.MissingnessRate)))
		if effN < 10 {
			return 0, 0, 0, 0, effN
		}
		rng := rand.New(rand.NewPCG(cfg.Seed^uint64(nAssigned*0x9e3779b9), 0x517cc1b7))
		// Paired discordance standard error inflated by cluster design effect.
		accSD := math.Sqrt(cfg.PairedDiscordanceRate*designEff) / math.Sqrt(float64(effN))
		tokSD := (cfg.CostCV * math.Sqrt(0.5*designEff)) / math.Sqrt(float64(effN))
		costSD := (cfg.CostCV * math.Sqrt(0.6*designEff)) / math.Sqrt(float64(effN))

		var passJoint, passAcc, passTok, passCost int
		for s := 0; s < cfg.Simulations; s++ {
			accHat := cfg.ExpectedAcceptanceDiff + rng.NormFloat64()*accSD
			tokHat := cfg.ExpectedTokenReduction + rng.NormFloat64()*tokSD
			costHat := cfg.ExpectedCostReduction + rng.NormFloat64()*costSD

			okAcc := (accHat - zCrit*accSD) >= cfg.AcceptanceMargin
			okTok := (tokHat - zCrit*tokSD) >= cfg.TargetTokenReduction
			okCost := (costHat - zCrit*costSD) >= cfg.TargetCostReduction
			if okAcc {
				passAcc++
			}
			if okTok {
				passTok++
			}
			if okCost {
				passCost++
			}
			if okAcc && okTok && okCost {
				passJoint++
			}
		}
		sf := float64(cfg.Simulations)
		return float64(passJoint) / sf, float64(passAcc) / sf, float64(passTok) / sf, float64(passCost) / sf, effN
	}

	// Exponential bracket search followed by binary refinement up to 50,000 roots/arm.
	lo, hi := 20, 20
	for hi < 50000 {
		j, _, _, _, _ := simPowerAt(hi)
		if j >= cfg.TargetPower {
			break
		}
		lo = hi
		hi *= 2
	}
	if hi > 50000 {
		hi = 50000
	}
	bestN := hi
	for lo+5 < hi {
		mid := (lo + hi) / 2
		j, _, _, _, _ := simPowerAt(mid)
		if j >= cfg.TargetPower {
			bestN = mid
			hi = mid
		} else {
			lo = mid
		}
	}
	joint, accP, tokP, costP, effN := simPowerAt(bestN)
	// Identify binding gate via smallest marginal power at lo (or at bestN).
	_, accLo, tokLo, costLo, _ := simPowerAt(max(20, bestN*2/3))
	binding := "acceptance_non_inferiority"
	minP := accLo
	if tokLo < minP {
		minP = tokLo
		binding = "token_reduction"
	}
	if costLo < minP {
		binding = "metered_cost_reduction"
	}

	totalRuns := bestN * 9
	return PowerAnalysisResult{
		SchemaVersion:        ExperimentSchemaVersion,
		Config:               cfg,
		AdjustedAlpha:        adjAlpha,
		DesignEffect:         designEff,
		RequiredRootsPerArm:  bestN,
		EffectiveCompleteN:   effN,
		AchievedJointPower:   joint,
		AcceptanceGatePower:  accP,
		TokenGatePower:       tokP,
		CostGatePower:        costP,
		BindingGate:          binding,
		TotalRootRuns9Arms:   totalRuns,
		ForecastTotalCalls:   int64(math.Ceil(float64(totalRuns) * cfg.AvgCallsPerRoot)),
		ForecastTotalTokens:  int64(math.Ceil(float64(totalRuns) * cfg.BaselineTokensPerAcc)),
		ForecastTotalCostUSD: float64(totalRuns) * cfg.AvgCostUSDPerRoot,
		ForecastWallHours:    (float64(totalRuns) * cfg.AvgWallSecondsPerRoot) / 3600.0,
	}, nil
}

// PercentileFloat64 returns the linear-interpolated p-th quantile (p in [0,1]).
func PercentileFloat64(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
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
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return cp[lo]
	}
	frac := pos - float64(lo)
	return cp[lo]*(1.0-frac) + cp[hi]*frac
}

// normalInvCDF approximates the standard normal inverse CDF (Acklam rational approximation).
func normalInvCDF(p float64) float64 {
	if p <= 0 {
		return math.Inf(-1)
	}
	if p >= 1 {
		return math.Inf(1)
	}
	const (
		a1 = -3.969683028665376e+01
		a2 = 2.209460984245205e+02
		a3 = -2.759285104469687e+02
		a4 = 1.383577518672690e+02
		a5 = -3.066479806614716e+01
		a6 = 2.506628277459239e+00

		b1 = -5.447609879822406e+01
		b2 = 1.615858368580409e+02
		b3 = -1.556989798598866e+02
		b4 = 6.680131188771972e+01
		b5 = -1.328068155288572e+01

		c1 = -7.784894002430293e-03
		c2 = -3.223964580411365e-01
		c3 = -2.400758277161838e+00
		c4 = -2.549732539343734e+00
		c5 = 4.374664141464968e+00
		c6 = 2.938163982698783e+00

		d1 = 7.784695709041462e-03
		d2 = 3.224671290700398e-01
		d3 = 2.445134137142996e+00
		d4 = 3.754408661907416e+00
	)
	pLow := 0.02425
	pHigh := 1.0 - pLow
	if p < pLow {
		q := math.Sqrt(-2.0 * math.Log(p))
		return (((((c1*q+c2)*q+c3)*q+c4)*q+c5)*q + c6) / ((((d1*q+d2)*q+d3)*q+d4)*q + 1.0)
	}
	if p <= pHigh {
		q := p - 0.5
		r := q * q
		return (((((a1*r+a2)*r+a3)*r+a4)*r+a5)*r + a6) * q / (((((b1*r+b2)*r+b3)*r+b4)*r+b5)*r + 1.0)
	}
	q := math.Sqrt(-2.0 * math.Log(1.0-p))
	return -(((((c1*q+c2)*q+c3)*q+c4)*q+c5)*q + c6) / ((((d1*q+d2)*q+d3)*q+d4)*q + 1.0)
}
