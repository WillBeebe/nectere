package contract

import (
	"embed"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

//go:embed testdata/golden/*.json
var goldenFS embed.FS

// GoldenTurnCase pairs a frozen TurnEvent + DecisionSnapshot with the exact
// expected DecisionBatch and assertions for Packages C, D, E, H, and J.
type GoldenTurnCase struct {
	Name                  string           `json:"name"`
	SectionRef            string           `json:"section_ref"`
	Description           string           `json:"description"`
	Event                 TurnEvent        `json:"event"`
	Snapshot              DecisionSnapshot `json:"snapshot"`
	ExpectedDecision      DecisionBatch    `json:"expected_decision"`
	ExpectedCard          *DecisionCard    `json:"expected_card,omitempty"`
	SecondConcurrentEvent *TurnEvent       `json:"second_concurrent_event,omitempty"`
	MaxTotalNewStarts     int              `json:"max_total_new_starts,omitempty"`
	RequiresNonTurnReeval bool             `json:"requires_non_turn_reeval,omitempty"`
}

// FivePlusSixtySuite holds all five §1.1 fixtures.
type FivePlusSixtySuite struct {
	SchemaVersion string           `json:"schema_version"`
	Cases         []GoldenTurnCase `json:"cases"`
}

// ContractionStep models one progressive release or demand update in 64 -> 10.
type ContractionStep struct {
	StepName              string               `json:"step_name"`
	Demand                *DemandSpec          `json:"demand,omitempty"`
	ExpectedDemandStatus  DemandRevisionStatus `json:"expected_demand_status,omitempty"`
	ReleasedCount         int                  `json:"released_count,omitempty"`
	ExpectedLiveActive    int                  `json:"expected_live_active"`
	ExpectedDraining      int                  `json:"expected_draining"`
	ExpectedAvailablePool int                  `json:"expected_available_pool"`
	ExpectedSwarmBClaimed int                  `json:"expected_swarm_b_claimed"`
}

// SixtyFourToTenFixture freezes the §1.5 / §8.5 elastic contraction scenario.
type SixtyFourToTenFixture struct {
	SchemaVersion string            `json:"schema_version"`
	PoolEnvelope  PoolEnvelope      `json:"pool_envelope"`
	SlotProfile   ResourceProfile   `json:"slot_profile"`
	Steps         []ContractionStep `json:"steps"`
}

// ParkedReviewerFixture freezes the §3:171 / §5:246 / §8.5 no-withholding and
// parked-swarm independent reviewer wake scenario.
type ParkedReviewerFixture struct {
	SchemaVersion     string           `json:"schema_version"`
	PoolEnvelope      PoolEnvelope     `json:"pool_envelope"`
	IncumbentHeld     []HeldEntry      `json:"incumbent_held"`
	WaitingLargeJob   ExecutionRequest `json:"waiting_large_job"`
	ParkedReviewerJob ExecutionRequest `json:"parked_reviewer_job"`
	ReleaseEvent      TurnEvent        `json:"release_event"`
	ExpectedLargeFit  bool             `json:"expected_large_fit"`
	ExpectedLargeWhy  string           `json:"expected_large_limiting"`
	ExpectedReviewFit bool             `json:"expected_review_fit"`
}

// SyntheticJob models one job in the Revision 5 §5:290 8-core trace.
type SyntheticJob struct {
	ID              string `json:"id"`
	RootID          string `json:"root_id"`
	Cores           int    `json:"cores"`
	DurationSeconds int    `json:"duration_seconds"`
	AlreadyRunning  bool   `json:"already_running,omitempty"`
	ArrivalOrder    int    `json:"arrival_order"`
}

// SyntheticRuleOutcome records exact deterministic trace arithmetic.
type SyntheticRuleOutcome struct {
	Rule            string `json:"rule"`
	LargeJobStartS  int    `json:"large_job_start_s"`
	BatchEndS       int    `json:"batch_end_s"`
	IdleCoreSeconds int    `json:"idle_core_seconds"`
}

// EightCoreTraceFixture freezes the Revision 5 §5:290-298 arithmetic trace.
type EightCoreTraceFixture struct {
	SchemaVersion string                 `json:"schema_version"`
	TotalCores    int                    `json:"total_cores"`
	Jobs          []SyntheticJob         `json:"jobs"`
	Expected      []SyntheticRuleOutcome `json:"expected"`
}

// RaceAndReplayFixture freezes multi-runner conflict, crash-boundary, epoch
// bump, reboot, and quarantine test inputs (Revision 5 §6 and §8.5).
type RaceAndReplayFixture struct {
	SchemaVersion       string           `json:"schema_version"`
	PoolEnvelope        PoolEnvelope     `json:"pool_envelope"`
	Profile             ResourceProfile  `json:"profile"`
	RunnerARequest      ExecutionRequest `json:"runner_a_request"`
	RunnerAConflictReq  ExecutionRequest `json:"runner_a_conflict_req"`
	RunnerBRequest      ExecutionRequest `json:"runner_b_request"`
	InitialGrantA       ComputeGrant     `json:"initial_grant_a"`
	ValidClosedReceiptA TerminalReceipt  `json:"valid_closed_receipt_a"`
}

// MissedParallelismCase freezes one Revision 5 §8.1 interval arithmetic case.
type MissedParallelismCase struct {
	Name             string                  `json:"name"`
	Sample           MissedParallelismSample `json:"sample"`
	ExpectedTaskSecs float64                 `json:"expected_task_seconds"`
}

// MissedParallelismSuite freezes all §8.1 arithmetic cases.
type MissedParallelismSuite struct {
	SchemaVersion string                  `json:"schema_version"`
	Cases         []MissedParallelismCase `json:"cases"`
}

// GoldenFixtures bundles all frozen Package B golden fixtures for direct
// consumption by Packages C-H, I, and J.
type GoldenFixtures struct {
	FivePlusSixty     FivePlusSixtySuite     `json:"five_plus_sixty"`
	SixtyFourToTen    SixtyFourToTenFixture  `json:"sixty_four_to_ten"`
	ParkedReviewer    ParkedReviewerFixture  `json:"parked_reviewer"`
	EightCoreTrace    EightCoreTraceFixture  `json:"eight_core_trace"`
	RaceAndReplay     RaceAndReplayFixture   `json:"race_and_replay"`
	MissedParallelism MissedParallelismSuite `json:"missed_parallelism"`
}

// LoadGoldenFixtures decodes the embedded canonical JSON fixtures from
// testdata/golden/*.json.
func LoadGoldenFixtures() (GoldenFixtures, error) {
	var out GoldenFixtures
	if err := loadGoldenJSON("testdata/golden/five_plus_sixty.json", &out.FivePlusSixty); err != nil {
		return GoldenFixtures{}, err
	}
	if err := loadGoldenJSON("testdata/golden/sixty_four_to_ten.json", &out.SixtyFourToTen); err != nil {
		return GoldenFixtures{}, err
	}
	if err := loadGoldenJSON("testdata/golden/parked_reviewer.json", &out.ParkedReviewer); err != nil {
		return GoldenFixtures{}, err
	}
	if err := loadGoldenJSON("testdata/golden/eight_core_trace.json", &out.EightCoreTrace); err != nil {
		return GoldenFixtures{}, err
	}
	if err := loadGoldenJSON("testdata/golden/race_and_replay.json", &out.RaceAndReplay); err != nil {
		return GoldenFixtures{}, err
	}
	if err := loadGoldenJSON("testdata/golden/missed_parallelism.json", &out.MissedParallelism); err != nil {
		return GoldenFixtures{}, err
	}
	return out, nil
}

func loadGoldenJSON(path string, dst any) error {
	raw, err := goldenFS.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read golden fixture %s: %w", path, err)
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("decode golden fixture %s: %w", path, err)
	}
	return nil
}

// BuildCanonicalGoldenFixtures constructs the exact canonical in-memory
// Package B fixture suite. Tests assert exact parity with testdata/golden/*.json.
func BuildCanonicalGoldenFixtures() (GoldenFixtures, error) {
	baseUTC := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	vocabDigest := VocabularyDigest()
	policyVer := "deterministic-elastic/v1"
	bootID := "boot-golden-01"
	planHead := strings.Repeat("a", 64)
	recipeDigest := strings.Repeat("1", 64)
	inputDigest := strings.Repeat("2", 64)
	scopeDigest := strings.Repeat("3", 64)

	stdProfile := ResourceProfile{
		ProfileID:       "profile-std-1c2g",
		ProfileRevision: 1,
		WorkClass:       WorkClassTest,
		Vector:          ResourceVector{CPUMilli: 1000, MemoryMiB: 2048},
		MaxRuntime:      5 * time.Minute,
		ZeroPriced:      true,
	}
	stdProfDigest, err := stdProfile.CanonicalDigest()
	if err != nil {
		return GoldenFixtures{}, err
	}

	makeReadyTasks := func(prefix string, count int, vec ResourceVector, serial bool) []ReadyTaskView {
		out := make([]ReadyTaskView, count)
		for i := 0; i < count; i++ {
			out[i] = ReadyTaskView{
				TaskName:            fmt.Sprintf("%s_%02d", prefix, i+1),
				Generation:          1,
				RequiredRole:        RoleWorker,
				ProfileID:           stdProfile.ProfileID,
				Vector:              vec.Clone(),
				CostTier:            "standard",
				DependencyUnlocking: i == 0 || !serial,
				CriticalPathWeight:  10,
			}
		}
		return out
	}
	makeActiveLeases := func(count int) []ActiveLeaseView {
		out := make([]ActiveLeaseView, count)
		for i := 0; i < count; i++ {
			out[i] = ActiveLeaseView{
				TaskName:   fmt.Sprintf("active_task_%02d", i+1),
				Generation: 1,
				MemberName: fmt.Sprintf("worker-%02d", i+1),
				MemberRole: RoleWorker,
				Elapsed:    15 * time.Second,
			}
		}
		return out
	}
	makeBaseDispositions := func() EightDispositions {
		return EightDispositions{
			Workforce:    DimensionDisposition{Dimension: DimWorkforce, Status: DispositionKeep, Reason: ReasonNoChange, Summary: "workforce aligned"},
			Graph:        DimensionDisposition{Dimension: DimGraph, Status: DispositionKeep, Reason: ReasonNoChange, Summary: "graph unchanged"},
			Progress:     DimensionDisposition{Dimension: DimProgress, Status: DispositionKeep, Reason: ReasonOK, Summary: "verified progress active"},
			Resources:    DimensionDisposition{Dimension: DimResources, Status: DispositionKeep, Reason: ReasonOK, Summary: "capacity fits"},
			Models:       DimensionDisposition{Dimension: DimModels, Status: DispositionKeep, Reason: ReasonNoChange, Summary: "model tiers fit"},
			Verification: DimensionDisposition{Dimension: DimVerification, Status: DispositionKeep, Reason: ReasonNoChange, Summary: "no pending reviews"},
			Cooperation:  DimensionDisposition{Dimension: DimCooperation, Status: DispositionKeep, Reason: ReasonNoChange, Summary: "no waiting sibling swarms"},
			Completion:   DimensionDisposition{Dimension: DimCompletion, Status: DispositionKeep, Reason: ReasonNoChange, Summary: "goal work in progress"},
		}
	}

	// --- 1. Five + Sixty Suite (all 5 Revision 5 §1.1 fixtures) ---
	pool65Env, err := DerivePoolEnvelope("pool-local-1", "inc-01",
		ResourceVector{CPUMilli: 80000, MemoryMiB: 163840},
		ResourceVector{CPUMilli: 80000, MemoryMiB: 163840},
	)
	if err != nil {
		return GoldenFixtures{}, err
	}

	// 1a: 60 independent unassigned fitting tasks -> target 65 in ONE decision.
	ev1a := TurnEvent{
		SchemaVersion:      SchemaVersion,
		EventID:            "ev-5p60-1a",
		Source:             SourceDriver,
		Runtime:            RuntimeAntigravity,
		SessionIncarnation: "sess-01",
		SwarmID:            "swarm-alpha",
		RootSwarmID:        "swarm-alpha",
		MemberName:         "worker-01",
		MemberRole:         RoleWorker,
		LogicalTurnID:      "turn-147",
		Phase:              PhasePostTurn,
		MonotonicSeq:       1,
		TaskName:           "active_task_01",
		TaskGeneration:     1,
		ObservedAt:         baseUTC,
		BootElapsed:        30 * time.Second,
		Progress:           ProgressDelta{VerifiedCheckpoints: 1, Elapsed: 2 * time.Second},
	}
	snap1a := DecisionSnapshot{
		SchemaVersion:     SchemaVersion,
		VocabularyVersion: VocabularyVersion,
		VocabularyDigest:  vocabDigest,
		SnapshotID:        "snap-5p60-1a",
		TriggerEventID:    ev1a.EventID,
		TriggerPhase:      ev1a.Phase,
		ObservedAt:        baseUTC,
		BootID:            bootID,
		BootElapsed:       30 * time.Second,
		SwarmID:           "swarm-alpha",
		RootSwarmID:       "swarm-alpha",
		PlanHead:          planHead,
		TaskGenerations:   map[string]uint64{"active_task_01": 1},
		WorkforceRev:      10,
		DemandRev:         1,
		PolicyVersion:     policyVer,
		PoolRev:           10,
		CapabilityRev:     1,
		QuotaRev:          1,
		Workforce: WorkforceCounts{
			Desired: 5, Admitted: 5, Starting: 0, Active: 5, Parked: 4, Draining: 0,
			AdditionalOpenings: 60, MaxMemberSlots: 65,
		},
		Frontier: FrontierSummary{
			ReadyTasks:   makeReadyTasks("ready_work", 60, stdProfile.Vector, false),
			ActiveLeases: makeActiveLeases(5),
		},
		Pool: PoolCapacitySnapshot{
			PoolID: pool65Env.PoolID, PoolIncarnation: pool65Env.PoolIncarnation, OwnerEpoch: 1,
			Envelope: pool65Env.Effective,
			Used:     ResourceVector{CPUMilli: 5000, MemoryMiB: 10240},
			Free:     ResourceVector{CPUMilli: 75000, MemoryMiB: 153600},
		},
		Quota:         QuotaSnapshot{QuotaRev: 1, BudgetRemainingPct: 90, QuotaRemainingPct: 90},
		TrustedSource: true,
	}
	dig1a, err := snap1a.CanonicalDigest()
	if err != nil {
		return GoldenFixtures{}, err
	}
	disp1a := makeBaseDispositions()
	disp1a.Workforce = DimensionDisposition{Dimension: DimWorkforce, Status: DispositionAct, Reason: ReasonOK, Summary: "expand to 65 in one batch: reuse 4 parked and spawn 56"}
	disp1a.Resources = DimensionDisposition{Dimension: DimResources, Status: DispositionAct, Reason: ReasonOK, Summary: "all 60 profiles fit in local pool"}
	dec1a := DecisionBatch{
		SchemaVersion:        SchemaVersion,
		VocabularyVersion:    VocabularyVersion,
		VocabularyDigest:     vocabDigest,
		DecisionID:           "dec-5p60-1a",
		SnapshotID:           snap1a.SnapshotID,
		SnapshotDigest:       dig1a,
		TriggerEventID:       ev1a.EventID,
		SwarmID:              snap1a.SwarmID,
		PolicyVersion:        policyVer,
		Dispositions:         disp1a,
		TargetActive:         65,
		ExpectedWorkforceRev: snap1a.WorkforceRev,
		ExpectedDemandRev:    snap1a.DemandRev,
		ExpectedPlanHead:     planHead,
		Actions: []Action{
			{
				ActionID:      "act-1a-wake",
				Kind:          ActionWakeMember,
				Dimension:     DimWorkforce,
				Subject:       ActionSubject{GroupID: "workers-main"},
				AuthorityMode: AuthorityAutoApply,
				Preconditions: ActionPreconditions{ExpectedWorkforceRev: 10, ExpectedDemandRev: 1},
				Reason:        ReasonOK,
				Params:        ActionParams{ReuseIdleCount: 4},
			},
			{
				ActionID:         "act-1a-expand",
				Kind:             ActionExpand,
				Dimension:        DimWorkforce,
				Subject:          ActionSubject{GroupID: "workers-main"},
				AuthorityMode:    AuthorityAutoApply,
				Preconditions:    ActionPreconditions{ExpectedWorkforceRev: 10, ExpectedDemandRev: 1, ExpectedPoolRev: 10},
				DependsOnActions: []string{"act-1a-wake"},
				Reason:           ReasonOK,
				Params:           ActionParams{TargetSlots: 65, DeltaSlots: 60, ReuseIdleCount: 4, SpawnBatchCount: 56, ProfileID: stdProfile.ProfileID},
			},
		},
		EvaluatedAt:       baseUTC.Add(time.Millisecond),
		EvaluationLatency: time.Millisecond,
	}

	// 1b: 24 independent work items (5 running -> 19 ready) + 6 eligible reviews -> 30 active, explain 35 unused slots.
	ev1b := ev1a
	ev1b.EventID = "ev-5p60-1b"
	ev1b.MonotonicSeq = 2
	snap1b := snap1a.Clone()
	snap1b.SnapshotID = "snap-5p60-1b"
	snap1b.TriggerEventID = ev1b.EventID
	snap1b.Workforce.Parked = 0
	snap1b.Frontier.ReadyTasks = makeReadyTasks("work_item", 19, stdProfile.Vector, false)
	snap1b.Frontier.EligibleReviews = make([]EligibleReviewView, 6)
	for i := 0; i < 6; i++ {
		snap1b.Frontier.EligibleReviews[i] = EligibleReviewView{
			ReviewID:        fmt.Sprintf("rev_%02d", i+1),
			TaskName:        fmt.Sprintf("reported_task_%02d", i+1),
			Generation:      1,
			AuthorMember:    fmt.Sprintf("worker-%02d", (i%5)+1),
			ProfileID:       stdProfile.ProfileID,
			Vector:          stdProfile.Vector.Clone(),
			RequiredWitness: 2,
			ActiveWitness:   0,
		}
	}
	snap1b.Frontier.SplitCandidates = []SplitCandidateHint{
		{CandidateID: "split-1", ScopeDigest: scopeDigest, EstimatedChildren: 2},
		{CandidateID: "split-2", ScopeDigest: scopeDigest, EstimatedChildren: 2},
		{CandidateID: "split-3", ScopeDigest: scopeDigest, EstimatedChildren: 2},
		{CandidateID: "split-4", ScopeDigest: scopeDigest, EstimatedChildren: 2},
	}
	snap1b.Frontier.BlockedTasks = []BlockedTaskView{
		{TaskName: "dep_1", Blocker: BlockerDependency, Reason: ReasonWaitingDependency},
		{TaskName: "dep_2", Blocker: BlockerDependency, Reason: ReasonWaitingDependency},
		{TaskName: "dep_3", Blocker: BlockerDependency, Reason: ReasonWaitingDependency},
		{TaskName: "conflict_1", Blocker: BlockerWorkspaceConflict, Reason: ReasonWorkspaceConflict},
		{TaskName: "conflict_2", Blocker: BlockerWorkspaceConflict, Reason: ReasonWorkspaceConflict},
	}
	dig1b, err := snap1b.CanonicalDigest()
	if err != nil {
		return GoldenFixtures{}, err
	}
	disp1b := makeBaseDispositions()
	disp1b.Workforce = DimensionDisposition{Dimension: DimWorkforce, Status: DispositionAct, Reason: ReasonOK, Summary: "activate 19 workers and 6 independent reviewers for 30 active"}
	disp1b.Verification = DimensionDisposition{Dimension: DimVerification, Status: DispositionAct, Reason: ReasonOK, Summary: "start 6 eligible independent reviews in parallel"}
	disp1b.Graph = DimensionDisposition{Dimension: DimGraph, Status: DispositionKeep, Reason: ReasonNoChange, Summary: "4 split candidates noted; children not counted before commit"}
	dec1b := DecisionBatch{
		SchemaVersion:        SchemaVersion,
		VocabularyVersion:    VocabularyVersion,
		VocabularyDigest:     vocabDigest,
		DecisionID:           "dec-5p60-1b",
		SnapshotID:           snap1b.SnapshotID,
		SnapshotDigest:       dig1b,
		TriggerEventID:       ev1b.EventID,
		SwarmID:              snap1b.SwarmID,
		PolicyVersion:        policyVer,
		Dispositions:         disp1b,
		TargetActive:         30,
		ExpectedWorkforceRev: snap1b.WorkforceRev,
		ExpectedDemandRev:    snap1b.DemandRev,
		ExpectedPlanHead:     planHead,
		Actions: []Action{
			{
				ActionID:      "act-1b-verify",
				Kind:          ActionStartVerification,
				Dimension:     DimVerification,
				Subject:       ActionSubject{GroupID: "reviewers-main"},
				AuthorityMode: AuthorityAutoApply,
				Preconditions: ActionPreconditions{ExpectedWorkforceRev: 10, ExpectedDemandRev: 1},
				Reason:        ReasonOK,
				Params:        ActionParams{SpawnBatchCount: 6, ReviewTaskNames: []string{"reported_task_01", "reported_task_02", "reported_task_03", "reported_task_04", "reported_task_05", "reported_task_06"}},
			},
			{
				ActionID:      "act-1b-expand",
				Kind:          ActionExpand,
				Dimension:     DimWorkforce,
				Subject:       ActionSubject{GroupID: "workers-main"},
				AuthorityMode: AuthorityAutoApply,
				Preconditions: ActionPreconditions{ExpectedWorkforceRev: 10, ExpectedDemandRev: 1},
				Reason:        ReasonOK,
				Params:        ActionParams{TargetSlots: 30, DeltaSlots: 25, SpawnBatchCount: 19, ProfileID: stdProfile.ProfileID},
			},
		},
		UnusedSlotsExplanation: "35 additional openings remain idle because only 19 independent tasks and 6 eligible reviews are ready; 3 tasks wait on input dependencies and 2 have workspace conflicts",
		EvaluatedAt:            baseUTC.Add(2 * time.Millisecond),
		EvaluationLatency:      time.Millisecond,
	}
	card1b := &DecisionCard{
		DecisionID:          dec1b.DecisionID,
		TurnSequence:        147,
		Phase:               PhasePostTurn,
		PolicyVersion:       policyVer,
		Workforce:           snap1b.Workforce,
		ReadyWorkCount:      24,
		EligibleReviewCount: 6,
		SplitCandidateCount: 4,
		TargetActive:        30,
		Dispositions:        disp1b,
		BlockerCounts: map[ReasonCode]int{
			ReasonWaitingDependency: 3,
			ReasonWorkspaceConflict: 2,
		},
		ActionSummary:          []string{"expand: 19 work assignments + 6 independent reviews", "graph: 4 split candidates; no children counted before approval"},
		OutcomeSummary:         "pending dispatch receipts; not yet 30 active",
		UnusedSlotsExplanation: dec1b.UnusedSlotsExplanation,
	}

	// 1c: 5 serial tasks, no useful split/review/experiment -> stay at 5.
	ev1c := ev1a
	ev1c.EventID = "ev-5p60-1c"
	ev1c.MonotonicSeq = 3
	snap1c := snap1a.Clone()
	snap1c.SnapshotID = "snap-5p60-1c"
	snap1c.TriggerEventID = ev1c.EventID
	snap1c.Workforce.Parked = 0
	snap1c.Frontier.ReadyTasks = nil
	snap1c.Frontier.SerialFrontier = true
	dig1c, err := snap1c.CanonicalDigest()
	if err != nil {
		return GoldenFixtures{}, err
	}
	disp1c := makeBaseDispositions()
	disp1c.Workforce = DimensionDisposition{Dimension: DimWorkforce, Status: DispositionKeep, Reason: ReasonSerialFrontier, Summary: "stay at 5; serial frontier cannot use a sixth worker"}
	dec1c := DecisionBatch{
		SchemaVersion:          SchemaVersion,
		VocabularyVersion:      VocabularyVersion,
		VocabularyDigest:       vocabDigest,
		DecisionID:             "dec-5p60-1c",
		SnapshotID:             snap1c.SnapshotID,
		SnapshotDigest:         dig1c,
		TriggerEventID:         ev1c.EventID,
		SwarmID:                snap1c.SwarmID,
		PolicyVersion:          policyVer,
		Dispositions:           disp1c,
		TargetActive:           5,
		ExpectedWorkforceRev:   snap1c.WorkforceRev,
		ExpectedDemandRev:      snap1c.DemandRev,
		ExpectedPlanHead:       planHead,
		NoChangeReason:         ReasonSerialFrontier,
		NoChangeExplanation:    "all 5 active tasks are serial with no safe split, independent review, or bounded experiment; adding a sixth member would not advance the goal",
		UnusedSlotsExplanation: "60 member openings intentionally unused on serial frontier",
		EvaluatedAt:            baseUTC.Add(3 * time.Millisecond),
		EvaluationLatency:      time.Millisecond,
	}

	// 1d: 60 member openings, only 12 execution profiles fit in memory -> launch 12, record limiting dimension.
	ev1d := ev1a
	ev1d.EventID = "ev-5p60-1d"
	ev1d.MonotonicSeq = 4
	snap1d := snap1a.Clone()
	snap1d.SnapshotID = "snap-5p60-1d"
	snap1d.TriggerEventID = ev1d.EventID
	snap1d.Workforce.Parked = 0
	snap1d.Pool.Envelope = ResourceVector{CPUMilli: 64000, MemoryMiB: 34816} // 34 GiB total
	snap1d.Pool.Used = ResourceVector{CPUMilli: 5000, MemoryMiB: 10240}      // 10 GiB used
	snap1d.Pool.Free = ResourceVector{CPUMilli: 59000, MemoryMiB: 24576}     // 24 GiB free -> fits exactly 12 x 2 GiB profiles
	dig1d, err := snap1d.CanonicalDigest()
	if err != nil {
		return GoldenFixtures{}, err
	}
	disp1d := makeBaseDispositions()
	disp1d.Workforce = DimensionDisposition{Dimension: DimWorkforce, Status: DispositionAct, Reason: ReasonWaitingMemory, LimitingDimension: "memory_mib", Summary: "launch 12 fitting jobs instead of 60 blocked workers"}
	disp1d.Resources = DimensionDisposition{Dimension: DimResources, Status: DispositionBlocked, Reason: ReasonWaitingMemory, LimitingDimension: "memory_mib", Summary: "24576 MiB free fits 12 profiles; 48 deferred until release"}
	dec1d := DecisionBatch{
		SchemaVersion:        SchemaVersion,
		VocabularyVersion:    VocabularyVersion,
		VocabularyDigest:     vocabDigest,
		DecisionID:           "dec-5p60-1d",
		SnapshotID:           snap1d.SnapshotID,
		SnapshotDigest:       dig1d,
		TriggerEventID:       ev1d.EventID,
		SwarmID:              snap1d.SwarmID,
		PolicyVersion:        policyVer,
		Dispositions:         disp1d,
		TargetActive:         17,
		ExpectedWorkforceRev: snap1d.WorkforceRev,
		ExpectedDemandRev:    snap1d.DemandRev,
		ExpectedPlanHead:     planHead,
		Actions: []Action{
			{
				ActionID:      "act-1d-expand-12",
				Kind:          ActionExpand,
				Dimension:     DimWorkforce,
				Subject:       ActionSubject{GroupID: "workers-main"},
				AuthorityMode: AuthorityAutoApply,
				Preconditions: ActionPreconditions{ExpectedWorkforceRev: 10, ExpectedDemandRev: 1, ExpectedPoolRev: 10},
				Reason:        ReasonWaitingMemory,
				Params:        ActionParams{TargetSlots: 17, DeltaSlots: 12, SpawnBatchCount: 12, ProfileID: stdProfile.ProfileID},
			},
		},
		UnusedSlotsExplanation: "48 of 60 member openings held back because memory_mib fits only 12 new 2048 MiB profiles; reconsider on capacity release without waiting for a turn",
		EvaluatedAt:            baseUTC.Add(4 * time.Millisecond),
		EvaluationLatency:      time.Millisecond,
	}

	// 1e: 60 ready tasks, two concurrent turns observe the same opening -> apply once, rebase second, total <= 60.
	ev1eFirst := ev1a
	ev1eFirst.EventID = "ev-5p60-1e-turn-a"
	ev1eFirst.MonotonicSeq = 5
	ev1eSecond := ev1a
	ev1eSecond.EventID = "ev-5p60-1e-turn-b"
	ev1eSecond.MemberName = "worker-02"
	ev1eSecond.TaskName = "active_task_02"
	ev1eSecond.LogicalTurnID = "turn-148"
	ev1eSecond.MonotonicSeq = 1
	snap1e := snap1a.Clone()
	snap1e.SnapshotID = "snap-5p60-1e"
	snap1e.TriggerEventID = ev1eFirst.EventID
	dig1e, err := snap1e.CanonicalDigest()
	if err != nil {
		return GoldenFixtures{}, err
	}
	dec1e := dec1a
	dec1e.DecisionID = "dec-5p60-1e"
	dec1e.SnapshotID = snap1e.SnapshotID
	dec1e.SnapshotDigest = dig1e
	dec1e.TriggerEventID = ev1eFirst.EventID

	fivePlusSixty := FivePlusSixtySuite{
		SchemaVersion: SchemaVersion,
		Cases: []GoldenTurnCase{
			{
				Name:              "5+60_full_expansion",
				SectionRef:        "Revision 5 §1.1 row 1",
				Description:       "5 active, 60 openings, 60 fitting tasks -> target 65 in one decision, reuse idle first",
				Event:             ev1a,
				Snapshot:          snap1a,
				ExpectedDecision:  dec1a,
				MaxTotalNewStarts: 60,
			},
			{
				Name:              "5+60_mixed_work_and_reviews",
				SectionRef:        "Revision 5 §1.1 row 2",
				Description:       "24 work items (5 running) + 6 eligible reviews -> 30 active, explain 35 unused slots",
				Event:             ev1b,
				Snapshot:          snap1b,
				ExpectedDecision:  dec1b,
				ExpectedCard:      card1b,
				MaxTotalNewStarts: 25,
			},
			{
				Name:              "5+60_serial_restraint",
				SectionRef:        "Revision 5 §1.1 row 3",
				Description:       "5 serial tasks, no useful split/review/experiment -> stay at 5",
				Event:             ev1c,
				Snapshot:          snap1c,
				ExpectedDecision:  dec1c,
				MaxTotalNewStarts: 0,
			},
			{
				Name:                  "5+60_profile_bottleneck_12",
				SectionRef:            "Revision 5 §1.1 row 4",
				Description:           "60 openings but memory fits 12 profiles -> launch 12, record limiting memory_mib, reconsider on release",
				Event:                 ev1d,
				Snapshot:              snap1d,
				ExpectedDecision:      dec1d,
				MaxTotalNewStarts:     12,
				RequiresNonTurnReeval: true,
			},
			{
				Name:                  "5+60_concurrent_turns",
				SectionRef:            "Revision 5 §1.1 row 5",
				Description:           "60 ready tasks seen by two concurrent turns -> apply once, rebase second, total <= 60",
				Event:                 ev1eFirst,
				Snapshot:              snap1e,
				ExpectedDecision:      dec1e,
				SecondConcurrentEvent: &ev1eSecond,
				MaxTotalNewStarts:     60,
			},
		},
	}

	// --- 2. 64 -> 10 Elastic Contraction & Stale Replay Fixture (§1.5 / §8.5) ---
	pool64Env, err := DerivePoolEnvelope("pool-elastic-64", "inc-64-01",
		ResourceVector{CPUMilli: 64000, MemoryMiB: 131072},
		ResourceVector{CPUMilli: 64000, MemoryMiB: 131072},
	)
	if err != nil {
		return GoldenFixtures{}, err
	}
	dem64 := DemandSpec{
		PoolID: pool64Env.PoolID, SwarmID: "swarm-a", RootSwarmID: "swarm-a",
		DemandRev: 1, DesiredSlots: 64, ProfileCounts: map[string]int{stdProfile.ProfileID: 64},
		PriorityBand: PriorityNormal, UpdatedAt: baseUTC,
	}
	dem10 := DemandSpec{
		PoolID: pool64Env.PoolID, SwarmID: "swarm-a", RootSwarmID: "swarm-a",
		DemandRev: 2, DesiredSlots: 10, ProfileCounts: map[string]int{stdProfile.ProfileID: 10},
		PriorityBand: PriorityNormal, UpdatedAt: baseUTC.Add(10 * time.Second),
	}
	demStale64 := dem64
	demStale64.UpdatedAt = baseUTC.Add(25 * time.Second)

	sixtyFourToTen := SixtyFourToTenFixture{
		SchemaVersion: SchemaVersion,
		PoolEnvelope:  pool64Env,
		SlotProfile:   stdProfile,
		Steps: []ContractionStep{
			{
				StepName:              "fill_pool_64",
				Demand:                &dem64,
				ExpectedDemandStatus:  DemandApplied,
				ExpectedLiveActive:    64,
				ExpectedDraining:      0,
				ExpectedAvailablePool: 0,
				ExpectedSwarmBClaimed: 0,
			},
			{
				StepName:              "contract_target_to_10",
				Demand:                &dem10,
				ExpectedDemandStatus:  DemandApplied,
				ExpectedLiveActive:    10,
				ExpectedDraining:      54,
				ExpectedAvailablePool: 0,
				ExpectedSwarmBClaimed: 0,
			},
			{
				StepName:              "drain_20_progressive_reuse",
				ReleasedCount:         20,
				ExpectedLiveActive:    10,
				ExpectedDraining:      34,
				ExpectedAvailablePool: 20,
				ExpectedSwarmBClaimed: 20,
			},
			{
				StepName:              "replay_stale_target_64_rejected",
				Demand:                &demStale64,
				ExpectedDemandStatus:  DemandStaleRejected,
				ExpectedLiveActive:    10,
				ExpectedDraining:      34,
				ExpectedAvailablePool: 0,
				ExpectedSwarmBClaimed: 20,
			},
			{
				StepName:              "drain_remaining_34",
				ReleasedCount:         34,
				ExpectedLiveActive:    10,
				ExpectedDraining:      0,
				ExpectedAvailablePool: 34,
				ExpectedSwarmBClaimed: 54,
			},
		},
	}

	// --- 3. Parked Reviewer & No Future Withholding Fixture (§3:171, §5:246, §8.5) ---
	pool16Env, err := DerivePoolEnvelope("pool-worked-16", "inc-16-01",
		ResourceVector{CPUMilli: 16000, MemoryMiB: 32768},
		ResourceVector{CPUMilli: 16000, MemoryMiB: 32768},
	)
	if err != nil {
		return GoldenFixtures{}, err
	}
	largeProfile := ResourceProfile{
		ProfileID: "profile-large-4c6g", ProfileRevision: 1, WorkClass: WorkClassTest,
		Vector: ResourceVector{CPUMilli: 4000, MemoryMiB: 6144}, MaxRuntime: 5 * time.Minute, ZeroPriced: true,
	}
	largeProfDig, err := largeProfile.CanonicalDigest()
	if err != nil {
		return GoldenFixtures{}, err
	}
	reviewProfile := ResourceProfile{
		ProfileID: "profile-review-2c4g", ProfileRevision: 1, WorkClass: WorkClassVerification,
		Vector: ResourceVector{CPUMilli: 2000, MemoryMiB: 4096}, MaxRuntime: 5 * time.Minute, ZeroPriced: true,
	}
	reviewProfDig, err := reviewProfile.CanonicalDigest()
	if err != nil {
		return GoldenFixtures{}, err
	}

	parkedReviewer := ParkedReviewerFixture{
		SchemaVersion: SchemaVersion,
		PoolEnvelope:  pool16Env,
		IncumbentHeld: []HeldEntry{
			{
				ReservationID:   "res-incumbent-1",
				ScopeName:       "nectere-lease-00000000000000000000000000000001.service",
				OwnerKnown:      true,
				ScopeRecognized: true,
				Vector:          ResourceVector{CPUMilli: 12000, MemoryMiB: 28672},
			},
		},
		WaitingLargeJob: ExecutionRequest{
			SchemaVersion: SchemaVersion,
			Key: ExecutionKey{
				Authority: CallerAuthority{
					PoolID: pool16Env.PoolID, PoolIncarnation: pool16Env.PoolIncarnation,
					RunnerID: "runner-a", OperatorPrincipal: "principal-local",
					RootSwarmID: "swarm-a", SwarmID: "swarm-a", AuthKind: AuthTaskLease,
					TaskID: "task-large", LeaseID: "lease-large", LeaseGeneration: 1,
					ProtocolID: "proto-1", WorkerID: "worker-a", GrantDigest: scopeDigest,
				},
				InvocationID: "inv-large-1", Attempt: 1,
			},
			RecipeDigest: recipeDigest, InputSnapshotDigest: inputDigest,
			ProfileID: largeProfile.ProfileID, ProfileRevision: 1, ProfileDigest: largeProfDig,
			Vector: largeProfile.Vector, MaxRuntime: 5 * time.Minute,
			HardStopUTC: baseUTC.Add(10 * time.Minute), BootDeadline: 10 * time.Minute,
			PermittedScopeDigest: scopeDigest, WorkClass: WorkClassTest, PriorityBand: PriorityNormal,
		},
		ParkedReviewerJob: ExecutionRequest{
			SchemaVersion: SchemaVersion,
			Key: ExecutionKey{
				Authority: CallerAuthority{
					PoolID: pool16Env.PoolID, PoolIncarnation: pool16Env.PoolIncarnation,
					RunnerID: "runner-b", OperatorPrincipal: "principal-local",
					RootSwarmID: "swarm-b", SwarmID: "swarm-b", AuthKind: AuthTaskLease,
					TaskID: "task-review", LeaseID: "lease-review", LeaseGeneration: 1,
					ProtocolID: "proto-2", WorkerID: "reviewer-parked", GrantDigest: scopeDigest,
				},
				InvocationID: "inv-review-1", Attempt: 1,
			},
			RecipeDigest: recipeDigest, InputSnapshotDigest: inputDigest,
			ProfileID: reviewProfile.ProfileID, ProfileRevision: 1, ProfileDigest: reviewProfDig,
			Vector: reviewProfile.Vector, MaxRuntime: 5 * time.Minute,
			HardStopUTC: baseUTC.Add(10 * time.Minute), BootDeadline: 10 * time.Minute,
			PermittedScopeDigest: scopeDigest, WorkClass: WorkClassVerification, PriorityBand: PriorityNormal,
		},
		ReleaseEvent: TurnEvent{
			SchemaVersion:      SchemaVersion,
			EventID:            "ev-parked-release-1",
			Source:             SourcePoolOwner,
			Runtime:            RuntimeFake,
			SessionIncarnation: "pool-owner-epoch-1",
			SwarmID:            "swarm-b",
			RootSwarmID:        "swarm-b",
			LogicalTurnID:      "pool-release-1",
			Phase:              PhaseCapacityRelease,
			MonotonicSeq:       1,
			ObservedAt:         baseUTC.Add(5 * time.Second),
			BootElapsed:        35 * time.Second,
		},
		ExpectedLargeFit:  false,
		ExpectedLargeWhy:  "memory_mib",
		ExpectedReviewFit: true,
	}

	// --- 4. Synthetic 8-Core Trace Fixture (§5:290-298) ---
	eightCore := EightCoreTraceFixture{
		SchemaVersion: SchemaVersion,
		TotalCores:    8,
		Jobs: []SyntheticJob{
			{ID: "incumbent-4c", RootID: "root-0", Cores: 4, DurationSeconds: 30, AlreadyRunning: true, ArrivalOrder: 0},
			{ID: "large-8c", RootID: "root-1", Cores: 8, DurationSeconds: 20, ArrivalOrder: 1},
			{ID: "small-1", RootID: "root-2", Cores: 4, DurationSeconds: 10, ArrivalOrder: 2},
			{ID: "small-2", RootID: "root-2", Cores: 4, DurationSeconds: 10, ArrivalOrder: 3},
			{ID: "small-3", RootID: "root-2", Cores: 4, DurationSeconds: 15, ArrivalOrder: 4},
			{ID: "small-4", RootID: "root-2", Cores: 4, DurationSeconds: 10, ArrivalOrder: 5},
			{ID: "small-5", RootID: "root-2", Cores: 4, DurationSeconds: 10, ArrivalOrder: 6},
			{ID: "small-6", RootID: "root-2", Cores: 4, DurationSeconds: 10, ArrivalOrder: 7},
			{ID: "small-7", RootID: "root-2", Cores: 4, DurationSeconds: 10, ArrivalOrder: 8},
		},
		Expected: []SyntheticRuleOutcome{
			{Rule: "strict_global_fifo", LargeJobStartS: 30, BatchEndS: 90, IdleCoreSeconds: 140},
			{Rule: "use_available_capacity_now", LargeJobStartS: 55, BatchEndS: 75, IdleCoreSeconds: 20},
			{Rule: "protected_backfill_rejected", LargeJobStartS: 30, BatchEndS: 80, IdleCoreSeconds: 60},
		},
	}

	// --- 5. Multi-Runner Race, Conflict, Crash & Replay Fixture (§6 / §8.5) ---
	poolRaceEnv, err := DerivePoolEnvelope("pool-race-1", "inc-race-01",
		ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
		ResourceVector{CPUMilli: 4000, MemoryMiB: 8192},
	)
	if err != nil {
		return GoldenFixtures{}, err
	}
	reqA := ExecutionRequest{
		SchemaVersion: SchemaVersion,
		Key: ExecutionKey{
			Authority: CallerAuthority{
				PoolID: poolRaceEnv.PoolID, PoolIncarnation: poolRaceEnv.PoolIncarnation,
				RunnerID: "runner-a", OperatorPrincipal: "principal-local",
				RootSwarmID: "root-a", SwarmID: "swarm-a", AuthKind: AuthTaskLease,
				TaskID: "task-a", LeaseID: "lease-a", LeaseGeneration: 1,
				ProtocolID: "proto-a", WorkerID: "worker-a", GrantDigest: scopeDigest,
			},
			InvocationID: "inv-a-1", Attempt: 1,
		},
		RecipeDigest: recipeDigest, InputSnapshotDigest: inputDigest,
		ProfileID: stdProfile.ProfileID, ProfileRevision: 1, ProfileDigest: stdProfDigest,
		Vector: stdProfile.Vector, MaxRuntime: 2 * time.Minute,
		HardStopUTC: baseUTC.Add(5 * time.Minute), BootDeadline: 5 * time.Minute,
		PermittedScopeDigest: scopeDigest, WorkClass: WorkClassVerification, PriorityBand: PriorityHigh,
	}
	reqAConflict := reqA
	reqAConflict.RecipeDigest = strings.Repeat("9", 64) // same ExecutionKey, changed recipe digest -> ErrRequestConflict
	reqADig, err := reqA.NormalizedDigest()
	if err != nil {
		return GoldenFixtures{}, err
	}
	reqB := ExecutionRequest{
		SchemaVersion: SchemaVersion,
		Key: ExecutionKey{
			Authority: CallerAuthority{
				PoolID: poolRaceEnv.PoolID, PoolIncarnation: poolRaceEnv.PoolIncarnation,
				RunnerID: "runner-b", OperatorPrincipal: "principal-local",
				RootSwarmID: "root-b", AuthKind: AuthBoundedLocalRun,
				LocalRunID: "local-verify-b-1", AuthorizedBy: "operator-local",
				RunExpiresAt: baseUTC.Add(5 * time.Minute), ScopeDigest: scopeDigest,
			},
			InvocationID: "inv-b-1", Attempt: 1,
		},
		RecipeDigest: recipeDigest, InputSnapshotDigest: inputDigest,
		ProfileID: stdProfile.ProfileID, ProfileRevision: 1, ProfileDigest: stdProfDigest,
		Vector: stdProfile.Vector, MaxRuntime: 2 * time.Minute,
		HardStopUTC: baseUTC.Add(5 * time.Minute), BootDeadline: 5 * time.Minute,
		PermittedScopeDigest: scopeDigest, WorkClass: WorkClassBuild, PriorityBand: PriorityNormal,
		CacheEligible: true, SingleFlightKey: "sf-key-b-1",
	}
	grantA := ComputeGrant{
		SchemaVersion:   SchemaVersion,
		Key:             reqA.Key,
		RequestDigest:   reqADig,
		OwnerEpoch:      1,
		ReservationID:   "res-race-a-1",
		FenceToken:      1,
		GrantedVector:   reqA.Vector,
		StartByUTC:      baseUTC.Add(time.Minute),
		StopByUTC:       baseUTC.Add(3 * time.Minute),
		StartByBoot:     time.Minute + time.Second,
		StopByBoot:      3*time.Minute + time.Second,
		BootID:          bootID,
		EnforcementMode: EnforcementTestDouble,
		ProfileDigest:   stdProfDigest,
		ScopeName:       "nectere-lease-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.service",
	}
	heldAt := baseUTC.Add(time.Second)
	startAt := baseUTC.Add(2 * time.Second)
	drainAt := baseUTC.Add(12 * time.Second)
	receiptA := TerminalReceipt{
		SchemaVersion: SchemaVersion,
		ReceiptID:     "rcpt-race-a-1",
		Key:           reqA.Key,
		RequestDigest: reqADig,
		HadGrant:      true,
		Grant:         &grantA,
		FinalState:    ExecClosed,
		Lifecycle: LifecycleTimestamps{
			QueuedAtUTC:   baseUTC,
			HeldAtUTC:     &heldAt,
			StartedAtUTC:  &startAt,
			DrainingAtUTC: &drainAt,
			ClosedAtUTC:   baseUTC.Add(13 * time.Second),
			ClosedAtBoot:  14 * time.Second,
		},
		TerminationReason: TerminationSucceeded,
		Disposition:       ReasonOK,
		Usage: ObservedResourceUsage{
			Known: true, PeakCPUMilli: 950, PeakMemoryMiB: 1536,
			CPUDuration: 9 * time.Second, WallDuration: 10 * time.Second,
		},
		ScopeEvidence: &ScopeEmptyEvidence{
			ScopeName:          grantA.ScopeName,
			BootID:             bootID,
			LaunchGateSealed:   true,
			ScopeEmpty:         true,
			RemainingProcs:     0,
			VerifiedAtUTC:      baseUTC.Add(13 * time.Second),
			VerifiedAtBoot:     14 * time.Second,
			VerificationMethod: "test_double",
		},
		ExecutionReceiptRef:    "exec-receipt-a-1",
		TaskAcceptanceSeparate: true,
	}

	raceAndReplay := RaceAndReplayFixture{
		SchemaVersion:       SchemaVersion,
		PoolEnvelope:        poolRaceEnv,
		Profile:             stdProfile,
		RunnerARequest:      reqA,
		RunnerAConflictReq:  reqAConflict,
		RunnerBRequest:      reqB,
		InitialGrantA:       grantA,
		ValidClosedReceiptA: receiptA,
	}

	// --- 6. Missed Parallelism Arithmetic Fixture (§8.1:350) ---
	missedSuite := MissedParallelismSuite{
		SchemaVersion: SchemaVersion,
		Cases: []MissedParallelismCase{
			{
				Name: "all_35_fit_for_10s",
				Sample: MissedParallelismSample{
					IntervalStart: baseUTC, IntervalEnd: baseUTC.Add(10 * time.Second),
					ReadyTotal: 40, RunningCount: 5, PendingLaunchCount: 0,
					JointlyFeasibleExtra: 35, MissedTaskSeconds: 350,
				},
				ExpectedTaskSecs: 350,
			},
			{
				Name: "only_12_fit_for_10s",
				Sample: MissedParallelismSample{
					IntervalStart: baseUTC, IntervalEnd: baseUTC.Add(10 * time.Second),
					ReadyTotal: 40, RunningCount: 5, PendingLaunchCount: 0,
					JointlyFeasibleExtra: 12, MissedTaskSeconds: 120,
					BlockersByReason: map[ReasonCode]int{ReasonWaitingMemory: 23},
				},
				ExpectedTaskSecs: 120,
			},
			{
				Name: "all_35_dispatched_pending_zero_missed",
				Sample: MissedParallelismSample{
					IntervalStart: baseUTC, IntervalEnd: baseUTC.Add(10 * time.Second),
					ReadyTotal: 40, RunningCount: 5, PendingLaunchCount: 35,
					JointlyFeasibleExtra: 35, MissedTaskSeconds: 0,
				},
				ExpectedTaskSecs: 0,
			},
		},
	}

	return GoldenFixtures{
		FivePlusSixty:     fivePlusSixty,
		SixtyFourToTen:    sixtyFourToTen,
		ParkedReviewer:    parkedReviewer,
		EightCoreTrace:    eightCore,
		RaceAndReplay:     raceAndReplay,
		MissedParallelism: missedSuite,
	}, nil
}
