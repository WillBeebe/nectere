package contract

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestProgressDeltaAndTurnEventValidation(t *testing.T) {
	// Messages, heartbeats, and retries alone NEVER count as verified progress.
	chatter := ProgressDelta{Messages: 12, Heartbeats: 40, Retries: 3, Elapsed: time.Minute}
	if chatter.HasVerifiedProgress() {
		t.Fatal("messages, heartbeats, and retries must not count as verified progress")
	}
	for name, pd := range map[string]ProgressDelta{
		"accepted":    {AcceptedOutputs: 1},
		"checkpoint":  {VerifiedCheckpoints: 1},
		"unlocked":    {UnlockedDependencies: 1},
		"uncertainty": {ResolvedUncertainties: 1},
	} {
		if !pd.HasVerifiedProgress() {
			t.Errorf("%s should count as verified progress", name)
		}
	}

	base := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	ev := TurnEvent{
		SchemaVersion:      SchemaVersion,
		EventID:            "ev-1",
		Source:             SourceDriver,
		Runtime:            RuntimeClaude,
		SessionIncarnation: "sess-1",
		SwarmID:            "swarm-1",
		RootSwarmID:        "swarm-1",
		MemberName:         "worker-1",
		MemberRole:         RoleWorker,
		LogicalTurnID:      "turn-1",
		Phase:              PhasePostTurn,
		MonotonicSeq:       1,
		TaskName:           "task-a",
		TaskGeneration:     1,
		ObservedAt:         base,
		BootElapsed:        5 * time.Second,
		Progress:           ProgressDelta{VerifiedCheckpoints: 1},
		Cogito: &CogitoObservation{
			ChangedSinceCheckpoint: true,
			Progress:               ProgressDelta{VerifiedCheckpoints: 1},
			Blocker:                BlockerNone,
			SafeYieldPoint:         true,
		},
	}
	if err := ev.Validate(); err != nil {
		t.Fatalf("valid TurnEvent rejected: %v", err)
	}

	// Missing task generation when task_name is set must fail.
	badGen := ev
	badGen.TaskGeneration = 0
	if err := badGen.Validate(); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("expected ErrInvalidEvent for zero task_generation, got %v", err)
	}

	// Raw filesystem path inside EvidenceRef must be rejected.
	badRef := ev
	badRef.EvidenceRefs = []EvidenceRef{{Kind: "artifact", RefID: "/home/user/secret.txt"}}
	if err := badRef.Validate(); !errors.Is(err, ErrPublicSafetyViolation) {
		t.Fatalf("expected ErrPublicSafetyViolation for path in EvidenceRef, got %v", err)
	}

	// SplitCandidateHint with shared mutable output and no isolated merge is unsafe.
	unsafeHint := SplitCandidateHint{CandidateID: "c1", ScopeDigest: strings.Repeat("a", 64), EstimatedChildren: 3, SharedMutableOutput: true}
	if unsafeHint.IsParallelSafe() {
		t.Fatal("shared mutable output without isolated outputs and merge must not be parallel-safe")
	}
	unsafeHint.HasIsolatedOutputsAndJoin = true
	if !unsafeHint.IsParallelSafe() {
		t.Fatal("isolated outputs with merge step should be parallel-safe")
	}
}

func TestTurnSequenceTrackerDedupeGapsAndConcurrency(t *testing.T) {
	tracker := NewTurnSequenceTracker()
	base := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	mk := func(id string, seq uint64) TurnEvent {
		return TurnEvent{
			SchemaVersion:      SchemaVersion,
			EventID:            id,
			Source:             SourceDriver,
			Runtime:            RuntimeCodex,
			SessionIncarnation: "sess-1",
			SwarmID:            "swarm-1",
			RootSwarmID:        "swarm-1",
			MemberName:         "worker-1",
			MemberRole:         RoleWorker,
			LogicalTurnID:      "turn-" + id,
			Phase:              PhasePostTurn,
			MonotonicSeq:       seq,
			ObservedAt:         base,
			BootElapsed:        time.Duration(seq) * time.Second,
		}
	}

	r1, err := tracker.Observe(mk("e1", 1))
	if err != nil || r1.Duplicate || r1.GapDetected || r1.OutOfOrder {
		t.Fatalf("unexpected seq 1 result: %+v err=%v", r1, err)
	}
	// Exact duplicate delivery must be detected idempotently.
	rDup, err := tracker.Observe(mk("e1", 1))
	if err != nil || !rDup.Duplicate {
		t.Fatalf("expected duplicate detection, got %+v err=%v", rDup, err)
	}
	// Missing seq 2 and 3 -> gap of 2 reported explicitly.
	rGap, err := tracker.Observe(mk("e4", 4))
	if err != nil || !rGap.GapDetected || rGap.MissingCount != 2 {
		t.Fatalf("expected gap of 2, got %+v err=%v", rGap, err)
	}
	if tracker.TotalMissingEvents() != 2 {
		t.Fatalf("expected TotalMissingEvents=2, got %d", tracker.TotalMissingEvents())
	}
	// Late out-of-order seq 2 with new event ID is flagged out_of_order.
	rLate, err := tracker.Observe(mk("e2-late", 2))
	if err != nil || !rLate.OutOfOrder {
		t.Fatalf("expected out_of_order for late seq 2, got %+v err=%v", rLate, err)
	}

	// Concurrent deduplication safety under -race.
	var wg sync.WaitGroup
	dupCount := 0
	var mu sync.Mutex
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, obsErr := tracker.Observe(mk("concurrent-5", 5))
			if obsErr != nil {
				t.Errorf("concurrent observe failed: %v", obsErr)
				return
			}
			if res.Duplicate {
				mu.Lock()
				dupCount++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if dupCount != 15 {
		t.Fatalf("expected exactly 15 duplicates out of 16 concurrent identical deliveries, got %d", dupCount)
	}
}

func TestMemoriaPinAbstentionAndSnapshotCloneDigest(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	validPin := &MemoriaPin{
		Room:          "room-runtime-v1",
		VersionSHA256: strings.Repeat("b", 64),
		ObservedAt:    now.Add(-5 * time.Minute),
		MaxAge:        time.Hour,
		Trusted:       true,
	}
	if abstain, _ := validPin.ShouldAbstain(now); abstain {
		t.Fatal("valid trusted fresh pin should not abstain")
	}
	if abstain, _ := (*MemoriaPin)(nil).ShouldAbstain(now); !abstain {
		t.Fatal("nil pin must abstain")
	}
	stalePin := *validPin
	stalePin.ObservedAt = now.Add(-2 * time.Hour)
	if abstain, why := stalePin.ShouldAbstain(now); !abstain || why != ReasonStaleAuthority {
		t.Fatalf("stale pin must abstain with stale_authority, got (%v, %s)", abstain, why)
	}
	untrustedPin := *validPin
	untrustedPin.Trusted = false
	if abstain, _ := untrustedPin.ShouldAbstain(now); !abstain {
		t.Fatal("untrusted pin must abstain")
	}
	tiedPin := *validPin
	tiedPin.Tied = true
	if abstain, _ := tiedPin.ShouldAbstain(now); !abstain {
		t.Fatal("tied pin must abstain")
	}

	fixtures, err := BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	snap := fixtures.FivePlusSixty.Cases[0].Snapshot
	d1, err := snap.CanonicalDigest()
	if err != nil {
		t.Fatalf("CanonicalDigest: %v", err)
	}
	cloned := snap.Clone()
	cloned.TaskGenerations["active_task_01"] = 99
	cloned.Frontier.ReadyTasks[0].TaskName = "mutated"
	d2, err := snap.CanonicalDigest()
	if err != nil {
		t.Fatalf("CanonicalDigest after clone mutation: %v", err)
	}
	if d1 != d2 {
		t.Fatal("mutating cloned snapshot altered original snapshot")
	}
	untrustedSnap := snap.Clone()
	untrustedSnap.TrustedSource = false
	if err := untrustedSnap.Validate(); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("untrusted snapshot should fail validation, got %v", err)
	}
}

func TestDecisionBatchCompatibilityOrderingAndAbstention(t *testing.T) {
	fixtures, err := BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	batch := fixtures.FivePlusSixty.Cases[0].ExpectedDecision
	if err := batch.Validate(); err != nil {
		t.Fatalf("canonical batch should validate: %v", err)
	}

	// Contradictory expand + contract on same group must fail.
	conflictBatch := batch
	conflictBatch.Actions = append(append([]Action{}, batch.Actions...), Action{
		ActionID:      "act-conflict-contract",
		Kind:          ActionContract,
		Dimension:     DimWorkforce,
		Subject:       ActionSubject{GroupID: "workers-main"},
		AuthorityMode: AuthorityAutoApply,
		Reason:        ReasonOK,
	})
	if err := conflictBatch.Validate(); !errors.Is(err, ErrIncompatibleActions) {
		t.Fatalf("expected ErrIncompatibleActions for expand+contract, got %v", err)
	}

	// Regression #1: multi-field ActionSubject must NOT bypass compatibility checks.
	multiFieldYield := batch
	multiFieldYield.Actions = append(append([]Action{}, batch.Actions...), Action{
		ActionID:      "act-conflict-yield-multifield",
		Kind:          ActionYield,
		Dimension:     DimCooperation,
		Subject:       ActionSubject{GroupID: "workers-main", MemberName: "worker-1"},
		AuthorityMode: AuthorityAutoApply,
		Reason:        ReasonOK,
	})
	if err := multiFieldYield.Validate(); !errors.Is(err, ErrIncompatibleActions) {
		t.Fatalf("multi-field ActionYield on shared GroupID must fail with ErrIncompatibleActions, got %v", err)
	}
	multiFieldContract := batch
	multiFieldContract.Actions = append(append([]Action{}, batch.Actions...), Action{
		ActionID:      "act-conflict-contract-multifield",
		Kind:          ActionContract,
		Dimension:     DimWorkforce,
		Subject:       ActionSubject{GroupID: "workers-main", MemberName: "worker-1"},
		AuthorityMode: AuthorityAutoApply,
		Reason:        ReasonOK,
	})
	if err := multiFieldContract.Validate(); !errors.Is(err, ErrIncompatibleActions) {
		t.Fatalf("multi-field ActionContract on shared GroupID must fail with ErrIncompatibleActions, got %v", err)
	}
	validSplit := &SplitSpec{
		ParentTaskName: "t1", ParentPlanHead: strings.Repeat("a", 64),
		JoinTaskName: "join_t1", JoinOwner: "coordinator", ReviewPolicyPreserved: true,
		Children: []SplitChildSpec{
			{ChildTaskName: "t1_a", InputPinDigest: strings.Repeat("1", 64), IsolatedOutputSlot: "s1", AcceptanceCriteria: "ok"},
			{ChildTaskName: "t1_b", InputPinDigest: strings.Repeat("1", 64), IsolatedOutputSlot: "s2", AcceptanceCriteria: "ok"},
		},
	}
	validMerge := &MergeSpec{
		SourceTaskNames: []string{"t1", "t2"}, MergedTaskName: "t12",
		PreservesAllChecks: true, PreservesProvenanceLinks: true,
	}
	splitMergeConflict := []Action{
		{ActionID: "split-1", Kind: ActionSplitTask, Dimension: DimGraph, Subject: ActionSubject{TaskName: "t1", MemberName: "m1"}, AuthorityMode: AuthorityAutoApply, Reason: ReasonOK, Params: ActionParams{Split: validSplit}},
		{ActionID: "merge-1", Kind: ActionMergeTasks, Dimension: DimGraph, Subject: ActionSubject{TaskName: "t1"}, AuthorityMode: AuthorityAutoApply, Reason: ReasonOK, Params: ActionParams{Merge: validMerge}},
	}
	if err := ValidateActionCompatibility(splitMergeConflict); !errors.Is(err, ErrIncompatibleActions) {
		t.Fatalf("multi-field SplitTask vs MergeTasks on shared TaskName must fail with ErrIncompatibleActions, got %v", err)
	}

	// Dependency cycle between actions must fail.
	cyclic := []Action{
		{ActionID: "a1", Kind: ActionWakeMember, Dimension: DimWorkforce, AuthorityMode: AuthorityAutoApply, Reason: ReasonOK, DependsOnActions: []string{"a2"}},
		{ActionID: "a2", Kind: ActionExpand, Dimension: DimWorkforce, AuthorityMode: AuthorityAutoApply, Reason: ReasonOK, DependsOnActions: []string{"a1"}},
	}
	if err := ValidateActionCompatibility(cyclic); !errors.Is(err, ErrActionDependencyCycle) {
		t.Fatalf("expected ErrActionDependencyCycle, got %v", err)
	}

	// Sorting actions enforces Revision 5 §1.3 execution order.
	unsorted := []Action{
		{ActionID: "z-propose", Kind: ActionEmitProposal, Dimension: DimCompletion, AuthorityMode: AuthorityProposalOnly, Reason: ReasonAuthorityExceeded},
		{ActionID: "e-expand", Kind: ActionExpand, Dimension: DimWorkforce, Subject: ActionSubject{GroupID: "g1"}, AuthorityMode: AuthorityAutoApply, Reason: ReasonOK},
		{ActionID: "w-wake", Kind: ActionWakeMember, Dimension: DimWorkforce, Subject: ActionSubject{GroupID: "g1"}, AuthorityMode: AuthorityAutoApply, Reason: ReasonOK},
		{ActionID: "v-verify", Kind: ActionStartVerification, Dimension: DimVerification, Subject: ActionSubject{GroupID: "rev"}, AuthorityMode: AuthorityAutoApply, Reason: ReasonOK},
		{ActionID: "c-contract", Kind: ActionContract, Dimension: DimWorkforce, Subject: ActionSubject{GroupID: "g-old"}, AuthorityMode: AuthorityAutoApply, Reason: ReasonOK},
	}
	sorted, err := SortActionsForExecution(unsorted)
	if err != nil {
		t.Fatalf("SortActionsForExecution: %v", err)
	}
	wantOrder := []ActionKind{ActionContract, ActionStartVerification, ActionWakeMember, ActionExpand, ActionEmitProposal}
	for i, want := range wantOrder {
		if sorted[i].Kind != want {
			t.Fatalf("sorted[%d] = %s, want %s", i, sorted[i].Kind, want)
		}
	}

	// Unknown disposition forbids speculative or graph-split mutations.
	unknownBatch := batch
	unknownBatch.Dispositions.Graph = DimensionDisposition{
		Dimension: DimGraph, Status: DispositionUnknown, Reason: ReasonMissingEvidence,
	}
	unknownBatch.Actions = []Action{{
		ActionID:      "act-bad-spec",
		Kind:          ActionExpand,
		Dimension:     DimWorkforce,
		AuthorityMode: AuthorityAutoApply,
		Reason:        ReasonOK,
		Params: ActionParams{
			Speculation: &SpeculationSpec{
				GroupID: "g1", BudgetLimitUnits: 10, Hypothesis: "h1",
				EvidenceTarget: "t1", StopRule: "first_pass", SafeCancellation: true,
			},
		},
	}}
	if err := unknownBatch.Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("speculation on unknown disposition must fail, got %v", err)
	}

	// Zero actions without no_change_explanation must fail.
	emptyBatch := batch
	emptyBatch.Actions = nil
	if err := emptyBatch.Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("empty batch without explanation must fail, got %v", err)
	}
}

func TestSplitMergeSpeculationAndPreconditions(t *testing.T) {
	validSplit := SplitSpec{
		ParentTaskName:        "validate_adapters",
		ParentPlanHead:        strings.Repeat("a", 64),
		JoinTaskName:          "join_adapters",
		JoinOwner:             "coordinator",
		ReviewPolicyPreserved: true,
		Children: []SplitChildSpec{
			{ChildTaskName: "adapter_1", InputPinDigest: strings.Repeat("1", 64), WritePaths: []string{"pkg/a"}, IsolatedOutputSlot: "slot_a", AcceptanceCriteria: "pass a"},
			{ChildTaskName: "adapter_2", InputPinDigest: strings.Repeat("1", 64), WritePaths: []string{"pkg/b"}, IsolatedOutputSlot: "slot_b", AcceptanceCriteria: "pass b"},
		},
	}
	if err := validSplit.Validate(); err != nil {
		t.Fatalf("valid split rejected: %v", err)
	}
	// Overlapping write paths rejected.
	overlap := validSplit
	overlap.Children = []SplitChildSpec{
		validSplit.Children[0],
		{ChildTaskName: "adapter_2", InputPinDigest: strings.Repeat("1", 64), WritePaths: []string{"pkg/a/sub"}, IsolatedOutputSlot: "slot_b", AcceptanceCriteria: "pass b"},
	}
	if err := overlap.Validate(); !errors.Is(err, ErrIncompatibleActions) {
		t.Fatalf("overlapping split write paths must fail, got %v", err)
	}
	// Active lease rewrite rejected.
	activeSplit := validSplit
	activeSplit.RewritesActiveLease = true
	if err := activeSplit.Validate(); !errors.Is(err, ErrActiveLeaseRewrite) {
		t.Fatalf("active lease rewrite split must fail, got %v", err)
	}

	// Merge converting reviewer into implementer rejected.
	badMerge := MergeSpec{
		SourceTaskNames:             []string{"t1", "t2"},
		MergedTaskName:              "t_all",
		PreservesAllChecks:          true,
		PreservesProvenanceLinks:    true,
		ConvertsReviewerToImplement: true,
	}
	if err := badMerge.Validate(); !errors.Is(err, ErrAuthorityDenied) {
		t.Fatalf("merge converting reviewer must fail, got %v", err)
	}

	// Speculation forbidding duplicate external effects.
	badSpec := SpeculationSpec{
		GroupID: "s1", BudgetLimitUnits: 5, Hypothesis: "h", EvidenceTarget: "e",
		StopRule: "stop", SafeCancellation: true, DuplicateExternalEffects: true,
	}
	if err := badSpec.Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("duplicate external effects speculation must fail, got %v", err)
	}

	// ActionPreconditions staleness checks.
	live := LiveRevisionState{
		PlanHead:        "head-2",
		TaskGenerations: map[string]uint64{"task-1": 2},
		ActiveLeases:    map[string]bool{"task-1": true},
		DemandRev:       4,
		WorkforceRev:    11,
		PoolRev:         7,
	}
	checks := []struct {
		name string
		act  Action
		want error
	}{
		{"stale_plan", Action{ActionID: "1", Preconditions: ActionPreconditions{ExpectedPlanHead: "head-1"}}, ErrStalePlanHead},
		{"stale_demand", Action{ActionID: "2", Preconditions: ActionPreconditions{ExpectedDemandRev: 3}}, ErrStaleDemandRevision},
		{"stale_workforce", Action{ActionID: "3", Preconditions: ActionPreconditions{ExpectedWorkforceRev: 10}}, ErrStaleWorkforceRevision},
		{"stale_pool", Action{ActionID: "4", Preconditions: ActionPreconditions{ExpectedPoolRev: 6}}, ErrStalePoolRevision},
		{"stale_task_gen", Action{ActionID: "5", Subject: ActionSubject{TaskName: "task-1"}, Preconditions: ActionPreconditions{ExpectedTaskGen: 1}}, ErrStaleTaskGeneration},
		{"active_lease", Action{ActionID: "6", Subject: ActionSubject{TaskName: "task-1"}, Preconditions: ActionPreconditions{ExpectedTaskGen: 2, RequiresLeaseStopped: true}}, ErrActiveLeaseRewrite},
	}
	for _, tc := range checks {
		if err := CheckActionPreconditions(tc.act, live); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
}

func TestDecisionCardPublicSafetyAndOutcomeSeparation(t *testing.T) {
	fixtures, err := BuildCanonicalGoldenFixtures()
	if err != nil {
		t.Fatalf("BuildCanonicalGoldenFixtures: %v", err)
	}
	card := *fixtures.FivePlusSixty.Cases[1].ExpectedCard
	if err := card.ValidatePublicSafe(); err != nil {
		t.Fatalf("canonical card should be public safe: %v", err)
	}
	for name, bad := range map[string]string{
		"unix_path":  "blocked at /home/user/repo/file.go",
		"swarm_id":   "waiting on swm-20261220-000000-abcdef12",
		"email":      "contact alice@example.com for approval",
		"prompt":     "prompt: secret task text",
		"transcript": "transcript: raw agent messages",
	} {
		dirty := card
		dirty.OutcomeSummary = bad
		if err := dirty.ValidatePublicSafe(); !errors.Is(err, ErrPublicSafetyViolation) {
			t.Errorf("%s: expected ErrPublicSafetyViolation, got %v", name, err)
		}
	}

	// Outcome claiming verified_progress with zero verified counts must fail.
	badOut := Outcome{
		SchemaVersion:    SchemaVersion,
		OutcomeID:        "out-1",
		DecisionID:       "dec-1",
		ActionIDs:        []string{"act-1"},
		SwarmID:          "swarm-1",
		PolicyVersion:    "v1",
		Status:           OutcomeVerifiedProgress,
		VerifiedProgress: ProgressDelta{Messages: 5, Heartbeats: 10},
		RecordedAt:       time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC),
	}
	if err := badOut.Validate(); !errors.Is(err, ErrInvalidDecision) {
		t.Fatalf("verified_progress outcome without verified progress must fail, got %v", err)
	}

	// Regression #4: Outcome.Validate must reject negative ObservedUsage when Known == true.
	negUsageOut := Outcome{
		SchemaVersion:    SchemaVersion,
		OutcomeID:        "out-neg-usage",
		DecisionID:       "dec-1",
		ActionIDs:        []string{"act-1"},
		SwarmID:          "swarm-1",
		PolicyVersion:    "v1",
		Status:           OutcomeVerifiedProgress,
		VerifiedProgress: ProgressDelta{VerifiedCheckpoints: 1},
		ObservedUsage:    &ObservedResourceUsage{Known: true, PeakCPUMilli: -100, PeakMemoryMiB: -1},
		RecordedAt:       time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC),
	}
	if err := negUsageOut.Validate(); !errors.Is(err, ErrInvalidDecision) || !errors.Is(err, ErrInvalidReceipt) {
		t.Fatalf("Outcome with negative ObservedUsage must fail validation, got %v", err)
	}
	// Unknown usage (Known == false) passes cleanly.
	unknownUsageOut := negUsageOut
	unknownUsageOut.ObservedUsage = &ObservedResourceUsage{Known: false}
	if err := unknownUsageOut.Validate(); err != nil {
		t.Fatalf("Outcome with Known=false ObservedUsage should pass: %v", err)
	}
}
