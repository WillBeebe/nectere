package revision_test

import (
	"context"
	"crypto/rand"
	"errors"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/revision"
	"github.com/WillBeebe/nexum/v3/nex"
)

type testHarness struct {
	t        *testing.T
	goals    *nex.GoalStore
	planner  nex.Identity
	pub      nex.Public
	signer   revision.PlanSigner
	proj     *revision.InMemoryProjectionStore
	journal  *revision.InMemoryCommitJournal
	coord    *revision.CommitCoordinator
	goalID   string
	baseHead string
	state    revision.GraphState
}

func newTestHarness(t *testing.T) *testHarness {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("rand key: %v", err)
	}
	storeDir := filepath.Join(t.TempDir(), "goals")
	if err := os.MkdirAll(storeDir, 0o700); err != nil {
		t.Fatalf("MkdirAll storeDir: %v", err)
	}
	goals, err := nex.OpenGoalStore(storeDir, key)
	if err != nil {
		t.Fatalf("OpenGoalStore: %v", err)
	}
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("NewIdentity: %v", err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatalf("Public: %v", err)
	}
	signer, err := revision.NewNexumIdentitySigner(id)
	if err != nil {
		t.Fatalf("NewNexumIdentitySigner: %v", err)
	}

	gSpec := nex.GoalSpec{
		Nonce:                "catena-rev5-goal-01",
		Purpose:              "Catena Revision 5 native reasoning loop test goal",
		ConstraintsHash:      nex.Hash("constraints/v1"),
		CompletionPolicyHash: nex.Hash("completion/v1"),
		Planners:             []nex.Public{pub},
	}
	goalID, err := goals.Create(gSpec)
	if err != nil {
		t.Fatalf("GoalStore.Create: %v", err)
	}

	// Seed an initial signed plan:
	//   upstream_build (accepted) -> validate_runtime_adapters (unclaimed, split target)
	//                             -> release_evidence (waiting_deps)
	//                             -> final_signoff (waiting_deps)
	// Plus two redundant pending tasks for merge/consolidation tests:
	//   lint_a, lint_b -> lint_report
	specUpstream := makeSeedTaskSpec(goalID, pub, "upstream_build", "Build core binary", "core", []string{"output"}, nil)
	specMatrix := makeSeedTaskSpec(goalID, pub, "validate_runtime_adapters", "Validate 4 runtime adapters", "adapters", []string{"output"}, []nex.PlannedDependency{
		{Input: "in_upstream", TaskID: specUpstream.ID(), Slot: "output", Outcome: nex.TaskAccepted},
	})
	specRelease := makeSeedTaskSpec(goalID, pub, "release_evidence", "Assemble release evidence", "evidence", []string{"output"}, []nex.PlannedDependency{
		{Input: "in_matrix", TaskID: specMatrix.ID(), Slot: "output", Outcome: nex.TaskAccepted},
	})
	specSignoff := makeSeedTaskSpec(goalID, pub, "final_signoff", "Final release signoff", "signoff", []string{"output"}, []nex.PlannedDependency{
		{Input: "in_release", TaskID: specRelease.ID(), Slot: "output", Outcome: nex.TaskAccepted},
	})
	specLintA := makeSeedTaskSpec(goalID, pub, "lint_a", "Lint adapters A", "lint-a", []string{"output"}, []nex.PlannedDependency{
		{Input: "in_upstream", TaskID: specUpstream.ID(), Slot: "output", Outcome: nex.TaskAccepted},
	})
	specLintB := makeSeedTaskSpec(goalID, pub, "lint_b", "Lint adapters B", "lint-b", []string{"output"}, []nex.PlannedDependency{
		{Input: "in_upstream", TaskID: specUpstream.ID(), Slot: "output", Outcome: nex.TaskAccepted},
	})
	specLintReport := makeSeedTaskSpec(goalID, pub, "lint_report", "Aggregate lint report", "lint-report", []string{"output"}, []nex.PlannedDependency{
		{Input: "in_lint_a", TaskID: specLintA.ID(), Slot: "output", Outcome: nex.TaskAccepted},
		{Input: "in_lint_b", TaskID: specLintB.ID(), Slot: "output", Outcome: nex.TaskAccepted},
	})

	initRev := nex.PlanRevision{
		GoalID:    goalID,
		Head:      goalID,
		Planner:   pub.ID(),
		RequestID: "seed-initial-plan",
		Tasks:     []nex.TaskSpec{specUpstream, specMatrix, specRelease, specSignoff, specLintA, specLintB, specLintReport},
	}
	head, err := goals.Apply(initRev, nex.Sign(id, nex.PlanSignatureDomain, initRev))
	if err != nil {
		t.Fatalf("seed GoalStore.Apply: %v", err)
	}

	reproHash := nex.Hash("method:reproduction/v1")
	state := revision.GraphState{
		SwarmID:           "swm-test-01",
		RootSwarmID:       "swm-test-01",
		GoalID:            goalID,
		Depth:             0,
		PlanHead:          head,
		PlanHeight:        1,
		SteeringEpoch:     1,
		WorkforceRev:      10,
		DemandRev:         5,
		PoolRev:           7,
		TargetSlots:       8,
		SwarmPathEnvelope: []string{"nectere/internal/turnloop", "nectere/docs"},
		PlannerAuthority:  pub,
		TaskOrder: []string{
			"upstream_build",
			"validate_runtime_adapters",
			"release_evidence",
			"final_signoff",
			"lint_a",
			"lint_b",
			"lint_report",
		},
		Tasks: map[string]*revision.TaskNode{
			"upstream_build": {
				Name:           "upstream_build",
				TaskID:         specUpstream.ID(),
				SpecRevision:   1,
				PlanRegistered: true,
				Kind:           revision.TaskKindImplementation,
				Status:         revision.StatusAccepted,
				Purpose:        specUpstream.Purpose,
				Scope:          specUpstream.Scope,
				Outputs:        []string{"output"},
				Generation:     1,
				AuthorMember:   "worker-01",
			},
			"validate_runtime_adapters": {
				Name:               "validate_runtime_adapters",
				TaskID:             specMatrix.ID(),
				SpecRevision:       1,
				PlanRegistered:     true,
				Kind:               revision.TaskKindImplementation,
				Status:             revision.StatusUnclaimed,
				Purpose:            specMatrix.Purpose,
				Scope:              specMatrix.Scope,
				AcceptanceCriteria: []string{"all 4 runtime adapters pass hook conformance"},
				RequiredChecks:     []string{"go_test_race", "contract_parity"},
				OwnedPaths:         []string{"nectere/internal/turnloop/adapters"},
				ReadPaths:          []string{"nectere/internal/turnloop/contract"},
				Outputs:            []string{"output"},
				Deps: []revision.TaskEdge{
					{TaskName: "upstream_build", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
				},
				Verification: revision.VerificationPolicy{
					MinWitnessCount:        2,
					RequiredWitnesses:      []string{"witness-1", "witness-2"},
					DissentPolicy:          revision.DissentPolicyBlockFast,
					RequireReproduction:    true,
					ReproductionMethodHash: reproHash,
				},
				Generation:         2,
				EstimatedCostUnits: 400,
				CostTier:           "standard",
				ProvenanceLinks:    []string{"prov:initial-matrix"},
			},
			"release_evidence": {
				Name:               "release_evidence",
				TaskID:             specRelease.ID(),
				SpecRevision:       1,
				PlanRegistered:     true,
				Kind:               revision.TaskKindImplementation,
				Status:             revision.StatusWaitingDeps,
				Purpose:            specRelease.Purpose,
				Scope:              specRelease.Scope,
				AcceptanceCriteria: []string{"evidence packet verified"},
				Outputs:            []string{"output"},
				Deps: []revision.TaskEdge{
					{TaskName: "validate_runtime_adapters", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
				},
				Generation: 1,
			},
			"final_signoff": {
				Name:               "final_signoff",
				TaskID:             specSignoff.ID(),
				SpecRevision:       1,
				PlanRegistered:     true,
				Kind:               revision.TaskKindImplementation,
				Status:             revision.StatusWaitingDeps,
				Purpose:            specSignoff.Purpose,
				Scope:              specSignoff.Scope,
				AcceptanceCriteria: []string{"release signed off"},
				Outputs:            []string{"output"},
				Deps: []revision.TaskEdge{
					{TaskName: "release_evidence", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
				},
				Generation: 1,
			},
			"lint_a": {
				Name:               "lint_a",
				TaskID:             specLintA.ID(),
				SpecRevision:       1,
				PlanRegistered:     true,
				Kind:               revision.TaskKindImplementation,
				Status:             revision.StatusUnclaimed,
				Purpose:            specLintA.Purpose,
				Scope:              specLintA.Scope,
				AcceptanceCriteria: []string{"lint_a clean"},
				RequiredChecks:     []string{"vet_a"},
				OwnedPaths:         []string{"nectere/internal/turnloop/adapters/a"},
				ReadOnly:           true,
				Outputs:            []string{"output"},
				Deps: []revision.TaskEdge{
					{TaskName: "upstream_build", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
				},
				Verification: revision.VerificationPolicy{
					MinWitnessCount:   1,
					RequiredWitnesses: []string{"witness-1"},
					DissentPolicy:     revision.DissentPolicyRecord,
				},
				Generation:         1,
				EstimatedCostUnits: 60,
				ProvenanceLinks:    []string{"prov:lint-a"},
			},
			"lint_b": {
				Name:               "lint_b",
				TaskID:             specLintB.ID(),
				SpecRevision:       1,
				PlanRegistered:     true,
				Kind:               revision.TaskKindImplementation,
				Status:             revision.StatusUnclaimed,
				Purpose:            specLintB.Purpose,
				Scope:              specLintB.Scope,
				AcceptanceCriteria: []string{"lint_b clean"},
				RequiredChecks:     []string{"vet_b"},
				OwnedPaths:         []string{"nectere/internal/turnloop/adapters/b"},
				ReadOnly:           true,
				Outputs:            []string{"output"},
				Deps: []revision.TaskEdge{
					{TaskName: "upstream_build", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
				},
				Verification: revision.VerificationPolicy{
					MinWitnessCount:   2,
					RequiredWitnesses: []string{"witness-1", "witness-2"},
					DissentPolicy:     revision.DissentPolicyBlockFast,
				},
				Generation:         1,
				EstimatedCostUnits: 60,
				ProvenanceLinks:    []string{"prov:lint-b"},
			},
			"lint_report": {
				Name:               "lint_report",
				TaskID:             specLintReport.ID(),
				SpecRevision:       1,
				PlanRegistered:     true,
				Kind:               revision.TaskKindImplementation,
				Status:             revision.StatusWaitingDeps,
				Purpose:            specLintReport.Purpose,
				Scope:              specLintReport.Scope,
				AcceptanceCriteria: []string{"combined lint report published"},
				Outputs:            []string{"output"},
				Deps: []revision.TaskEdge{
					{TaskName: "lint_a", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
					{TaskName: "lint_b", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
				},
				Generation: 1,
			},
		},
		Members: map[string]*revision.MemberDescriptor{
			"coordinator": {Name: "coordinator", Role: contract.RoleCoordinator, State: "active", CanAssignWitnesses: true},
			"worker-01":   {Name: "worker-01", Role: contract.RoleWorker, State: "active"},
			"worker-02":   {Name: "worker-02", Role: contract.RoleWorker, State: "idle"},
			"witness-1":   {Name: "witness-1", Role: contract.RoleVerifier, State: "parked"},
			"witness-2":   {Name: "witness-2", Role: contract.RoleVerifier, State: "parked"},
			"scout-1":     {Name: "scout-1", Role: contract.RoleWorker, SubRole: "attenuated_scout", State: "idle"},
			"planner-1":   {Name: "planner-1", Role: contract.RoleWorker, SubRole: "planner", State: "idle"},
			"exec-1":      {Name: "exec-1", Role: contract.RoleExec, State: "active"},
		},
		Budget: revision.BudgetState{
			TotalUnits:             1000,
			SpentUnits:             100,
			ReservedUnits:          100,
			MaxSingleRevisionUnits: 250,
			AllowExpansion:         true,
			ChargedActionIDs:       map[string]uint64{},
		},
	}
	// Make lint_a and lint_b have empty OwnedPaths since they are ReadOnly.
	state.Tasks["lint_a"].OwnedPaths = nil
	state.Tasks["lint_b"].OwnedPaths = nil

	proj := revision.NewInMemoryProjectionStore(state)
	journal := revision.NewInMemoryCommitJournal()
	coord, err := revision.NewCommitCoordinator(revision.CommitCoordinatorConfig{
		PlanStore:       revision.NewNexumGoalStoreAdapter(goals),
		Signer:          signer,
		ProjectionStore: proj,
		Journal:         journal,
	})
	if err != nil {
		t.Fatalf("NewCommitCoordinator: %v", err)
	}

	return &testHarness{
		t:        t,
		goals:    goals,
		planner:  id,
		pub:      pub,
		signer:   signer,
		proj:     proj,
		journal:  journal,
		coord:    coord,
		goalID:   goalID,
		baseHead: head,
		state:    state,
	}
}

func makeSeedTaskSpec(goalID string, pub nex.Public, name, purpose, scope string, outputs []string, planned []nex.PlannedDependency) nex.TaskSpec {
	return nex.TaskSpec{
		GoalID:              goalID,
		Nonce:               "task-" + name + "-r1",
		Purpose:             purpose,
		Scope:               scope,
		SpecificationHash:   nex.Hash("spec:" + name),
		AcceptanceHash:      nex.Hash("acc:" + name),
		FailurePolicyHash:   nex.Hash("fail:" + name),
		Authority:           pub,
		Outputs:             outputs,
		FailureOutputs:      []string{"failure"},
		PlannedDependencies: planned,
	}
}

func coordinatorActor() revision.ActorContext {
	return revision.ActorContext{
		MemberName:         "coordinator",
		Role:               contract.RoleCoordinator,
		CanAssignWitnesses: true,
	}
}

func buildRealMatrixSplit(t *testing.T, state revision.GraphState, proposalID string) revision.SplitJoinProposal {
	t.Helper()
	inputPin := nex.Hash("upstream_build_artifact_v1")
	req := revision.TestMatrixSplitRequest{
		ProposalID:     proposalID,
		Actor:          coordinatorActor(),
		ParentTaskName: "validate_runtime_adapters",
		JoinTaskName:   "validate_runtime_adapters_join",
		JoinOwner:      "worker-01",
		Reason:         "parallelize 4 independent runtime adapter conformance suites with isolated outputs and verified join",
		Entries: []revision.TestMatrixEntry{
			{
				ShardID:            "antigravity",
				SuiteName:          "adapter_antigravity",
				TargetLabel:        "antigravity",
				InputPinDigest:     inputPin,
				WritePaths:         []string{"nectere/internal/turnloop/adapters/antigravity"},
				RequiredChecks:     []string{"adapter_antigravity_test"},
				AcceptanceCriteria: []string{"antigravity hooks pass"},
				EstimatedCostUnits: 100,
			},
			{
				ShardID:            "claude",
				SuiteName:          "adapter_claude",
				TargetLabel:        "claude",
				InputPinDigest:     inputPin,
				WritePaths:         []string{"nectere/internal/turnloop/adapters/claude"},
				RequiredChecks:     []string{"adapter_claude_test"},
				AcceptanceCriteria: []string{"claude hooks pass"},
				EstimatedCostUnits: 100,
			},
			{
				ShardID:            "codex",
				SuiteName:          "adapter_codex",
				TargetLabel:        "codex",
				InputPinDigest:     inputPin,
				WritePaths:         []string{"nectere/internal/turnloop/adapters/codex"},
				RequiredChecks:     []string{"adapter_codex_test"},
				AcceptanceCriteria: []string{"codex hooks pass"},
				EstimatedCostUnits: 100,
			},
			{
				ShardID:            "opencode",
				SuiteName:          "adapter_opencode",
				TargetLabel:        "opencode",
				InputPinDigest:     inputPin,
				WritePaths:         []string{"nectere/internal/turnloop/adapters/opencode"},
				RequiredChecks:     []string{"adapter_opencode_test"},
				AcceptanceCriteria: []string{"opencode hooks pass"},
				EstimatedCostUnits: 100,
			},
		},
		JoinOverheadUnits:         25,
		CoordinationOverheadUnits: 15,
		EvidenceRefs: []contract.EvidenceRef{
			{Kind: "matrix_profile", RefID: "runtime-adapters-4way", Digest: inputPin},
		},
	}
	prop, err := revision.ProposeTestMatrixSplit(state, req)
	if err != nil {
		t.Fatalf("ProposeTestMatrixSplit: %v", err)
	}
	return prop
}

func buildValidLintMerge(state revision.GraphState, proposalID string) revision.MergeProposal {
	return revision.MergeProposal{
		ProposalID: proposalID,
		SwarmID:    state.SwarmID,
		Actor:      coordinatorActor(),
		Preconditions: revision.RevisionPreconditions{
			ExpectedPlanHead:      state.PlanHead,
			ExpectedPlanHeight:    state.PlanHeight,
			ExpectedSteeringEpoch: state.SteeringEpoch,
			ExpectedTaskGenerations: map[string]uint64{
				"lint_a": state.Tasks["lint_a"].Generation,
				"lint_b": state.Tasks["lint_b"].Generation,
			},
		},
		SourceTaskNames:          []string{"lint_a", "lint_b"},
		Reason:                   "merge redundant read-only adapter lint passes into one verified task",
		PreservesAllChecks:       true,
		PreservesProvenanceLinks: true,
		BudgetDeltaUnits:         0,
		MergedTask: revision.ProposedMergedTask{
			Name:               "lint_all_adapters",
			Kind:               revision.TaskKindImplementation,
			Purpose:            "Run combined lint_a and lint_b checks",
			Scope:              "lint-all",
			AcceptanceCriteria: []string{"lint_a clean", "lint_b clean"},
			RequiredChecks:     []string{"vet_a", "vet_b"},
			ReadOnly:           true,
			Outputs:            []string{"output"},
			Deps: []revision.TaskEdge{
				{TaskName: "upstream_build", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
			},
			Verification: revision.VerificationPolicy{
				MinWitnessCount:   2,
				RequiredWitnesses: []string{"witness-1", "witness-2"},
				DissentPolicy:     revision.DissentPolicyBlockFast,
			},
			AssignedMember:     "worker-02",
			EstimatedCostUnits: 80,
			ProvenanceLinks:    []string{"prov:lint-a", "prov:lint-b"},
		},
	}
}

func TestRealIndependentTestMatrixSplitJoin(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	preDigest, err := h.state.CanonicalDigest()
	if err != nil {
		t.Fatalf("preDigest: %v", err)
	}

	prop := buildRealMatrixSplit(t, h.state, "prop-matrix-4way")
	if prop.CostBenefit.EstimatedSpeedupFactor < 2.5 {
		t.Fatalf("expected strong parallel speedup for 4-way matrix, got %.2fx", prop.CostBenefit.EstimatedSpeedupFactor)
	}
	if prop.BudgetDeltaUnits != 40 {
		t.Fatalf("expected net budget delta 40 (440 - 400 parent credit), got %d", prop.BudgetDeltaUnits)
	}

	// Pure validation & compilation must NOT mutate state or GoalStore.
	prepared, err := revision.CompileSplitJoin(h.state, prop, v)
	if err != nil {
		t.Fatalf("CompileSplitJoin: %v", err)
	}
	afterCompileDigest, _ := h.state.CanonicalDigest()
	if afterCompileDigest != preDigest {
		t.Fatalf("CompileSplitJoin mutated caller GraphState")
	}
	planBefore, err := h.goals.View(h.goalID)
	if err != nil {
		t.Fatalf("GoalStore.View: %v", err)
	}
	if planBefore.Head != h.baseHead || len(planBefore.Revisions) != 1 {
		t.Fatalf("CompileSplitJoin implicitly mutated signed GoalStore: head=%s revs=%d", planBefore.Head, len(planBefore.Revisions))
	}

	// Verify compiled structure: 4 children + 1 join + 2 transitively re-anchored downstream tasks.
	if !prepared.CanAutoApply() {
		t.Fatalf("expected coordinator within-budget split to auto-apply")
	}
	if len(prepared.NewTasks) != 5 {
		t.Fatalf("expected 5 new tasks (4 shards + 1 join), got %d", len(prepared.NewTasks))
	}
	if len(prepared.RewiredDownstream) != 2 {
		t.Fatalf("expected 2 rewired/re-anchored downstream tasks (release_evidence + final_signoff), got %d", len(prepared.RewiredDownstream))
	}
	if prepared.RewiredDownstream[0].TaskName != "release_evidence" || !prepared.RewiredDownstream[0].DirectRewire {
		t.Fatalf("expected release_evidence directly rewired first, got %+v", prepared.RewiredDownstream[0])
	}
	if prepared.RewiredDownstream[1].TaskName != "final_signoff" || prepared.RewiredDownstream[1].DirectRewire {
		t.Fatalf("expected final_signoff transitively re-anchored second, got %+v", prepared.RewiredDownstream[1])
	}
	if err := contract.ValidateActionCompatibility(prepared.Actions); err != nil {
		t.Fatalf("compiled actions incompatible: %v", err)
	}

	// Commit through exact ApplyBoundary and verify against real nex.GoalStore.
	res, err := h.coord.Apply(context.Background(), prepared)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if res.NewPlanHead == h.baseHead || res.AlreadyApplied {
		t.Fatalf("unexpected commit result: %+v", res)
	}

	livePlan, err := h.goals.View(h.goalID)
	if err != nil {
		t.Fatalf("GoalStore.View after commit: %v", err)
	}
	if err := nex.VerifyGoalPlan(livePlan, h.goalID, res.NewPlanHead); err != nil {
		t.Fatalf("nex.VerifyGoalPlan failed: %v", err)
	}

	// Verify Nexum DAG scheduling semantics on live GoalPlan:
	// Once upstream_build is accepted, ALL 4 matrix shards become immediately ready
	// in parallel, while the join task waits until ALL 4 shards are accepted.
	postState, err := h.proj.LoadGraphState(context.Background(), h.state.SwarmID)
	if err != nil {
		t.Fatalf("LoadGraphState: %v", err)
	}
	completed := map[string]nex.TaskOutcome{
		postState.Tasks["upstream_build"].TaskID: nex.TaskAccepted,
	}
	ready1 := livePlan.ReadyTasks(completed)
	readyIDs1 := make(map[string]bool, len(ready1))
	for _, ts := range ready1 {
		readyIDs1[ts.ID()] = true
	}
	shardNames := []string{
		"validate_runtime_adapters_antigravity",
		"validate_runtime_adapters_claude",
		"validate_runtime_adapters_codex",
		"validate_runtime_adapters_opencode",
	}
	for _, sn := range shardNames {
		if !readyIDs1[postState.Tasks[sn].TaskID] {
			t.Fatalf("matrix shard %q should be immediately ready after upstream_build", sn)
		}
	}
	joinID := postState.Tasks["validate_runtime_adapters_join"].TaskID
	if readyIDs1[joinID] {
		t.Fatalf("join task should NOT be ready before all 4 matrix shards complete")
	}

	// Complete 3 of 4 shards -> join must still wait.
	for _, sn := range shardNames[:3] {
		completed[postState.Tasks[sn].TaskID] = nex.TaskAccepted
	}
	for _, ts := range livePlan.ReadyTasks(completed) {
		if ts.ID() == joinID {
			t.Fatalf("join became ready with only 3/4 matrix shards accepted")
		}
	}

	// Complete 4th shard -> join becomes ready, then release_evidence r2, then final_signoff r2!
	completed[postState.Tasks[shardNames[3]].TaskID] = nex.TaskAccepted
	joinReady := false
	for _, ts := range livePlan.ReadyTasks(completed) {
		if ts.ID() == joinID {
			joinReady = true
		}
	}
	if !joinReady {
		t.Fatalf("join did not become ready after all 4 shards completed")
	}

	completed[joinID] = nex.TaskAccepted
	relID := postState.Tasks["release_evidence"].TaskID
	relReady := false
	for _, ts := range livePlan.ReadyTasks(completed) {
		if ts.ID() == relID {
			relReady = true
		}
	}
	if !relReady {
		t.Fatalf("rewired release_evidence r2 did not become ready after join completed")
	}

	completed[relID] = nex.TaskAccepted
	signoffID := postState.Tasks["final_signoff"].TaskID
	signoffReady := false
	for _, ts := range livePlan.ReadyTasks(completed) {
		if ts.ID() == signoffID {
			signoffReady = true
		}
	}
	if !signoffReady {
		t.Fatalf("transitively re-anchored final_signoff r2 did not become ready after release_evidence completed")
	}

	// Verify cost-benefit rejection when overhead swamps parallel gain.
	slowProp := buildRealMatrixSplit(t, h.state, "prop-matrix-slow")
	slowProp.CostBenefit.JoinOverheadUnits = 250
	slowProp.CostBenefit.CoordinationOverheadUnits = 100
	slowProp.CostBenefit.EstimatedSpeedupFactor = 0.85
	_, err = v.ValidateSplitJoinProposal(h.state, slowProp)
	if !errors.Is(err, revision.ErrSplitNotCostEffective) {
		t.Fatalf("expected ErrSplitNotCostEffective, got %v", err)
	}
}

func TestContractGraphMutationValidatorAndGoldenFixtures(t *testing.T) {
	fixtures, err := contract.LoadGoldenFixtures()
	if err != nil {
		t.Fatalf("LoadGoldenFixtures: %v", err)
	}
	if len(fixtures.FivePlusSixty.Cases) < 2 {
		t.Fatalf("expected >=2 5+60 golden fixture cases")
	}
	snap := fixtures.FivePlusSixty.Cases[1].Snapshot.Clone() // 5+60_mixed_work_and_reviews
	v := revision.NewValidator(revision.ValidatorConfig{})

	validSplit := contract.SplitSpec{
		ParentTaskName: "ready_task_01",
		ParentPlanHead: snap.PlanHead,
		Children: []contract.SplitChildSpec{
			{
				ChildTaskName:      "ready_task_01_a",
				InputPinDigest:     nex.Hash("pin-a"),
				WritePaths:         []string{"pkg/a"},
				IsolatedOutputSlot: "slot_a",
				AcceptanceCriteria: "suite a passes",
			},
			{
				ChildTaskName:      "ready_task_01_b",
				InputPinDigest:     nex.Hash("pin-b"),
				WritePaths:         []string{"pkg/b"},
				IsolatedOutputSlot: "slot_b",
				AcceptanceCriteria: "suite b passes",
			},
		},
		JoinTaskName:          "ready_task_01_join",
		JoinOwner:             "coordinator",
		ReviewPolicyPreserved: true,
	}
	if err := v.ValidateSplit(snap, validSplit); err != nil {
		t.Fatalf("ValidateSplit valid golden case failed: %v", err)
	}

	// Stale plan head rejected.
	staleSplit := validSplit
	staleSplit.ParentPlanHead = "stale-head"
	if err := v.ValidateSplit(snap, staleSplit); !errors.Is(err, contract.ErrStalePlanHead) {
		t.Fatalf("expected ErrStalePlanHead, got %v", err)
	}

	// Active lease parent rejected.
	if len(snap.Frontier.ActiveLeases) > 0 {
		activeSplit := validSplit
		activeSplit.ParentTaskName = snap.Frontier.ActiveLeases[0].TaskName
		if err := v.ValidateSplit(snap, activeSplit); !errors.Is(err, contract.ErrActiveLeaseRewrite) {
			t.Fatalf("expected ErrActiveLeaseRewrite on active lease task, got %v", err)
		}
	}

	// Exhausted budget rejected on split.
	zeroBudgetSnap := snap.Clone()
	zeroBudgetSnap.Quota.BudgetRemainingPct = 0
	if err := v.ValidateSplit(zeroBudgetSnap, validSplit); !errors.Is(err, revision.ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded on 0%% budget, got %v", err)
	}

	// Valid merge against golden snapshot.
	validMerge := contract.MergeSpec{
		SourceTaskNames:          []string{"ready_task_02", "ready_task_03"},
		MergedTaskName:           "ready_task_02_03_merged",
		PreservesAllChecks:       true,
		PreservesProvenanceLinks: true,
	}
	if err := v.ValidateMerge(snap, validMerge); err != nil {
		t.Fatalf("ValidateMerge valid golden case failed: %v", err)
	}

	// Merging an eligible review with an implementation task rejected.
	if len(snap.Frontier.EligibleReviews) > 0 {
		badMerge := validMerge
		badMerge.SourceTaskNames = []string{snap.Frontier.EligibleReviews[0].TaskName, "ready_task_02"}
		if err := v.ValidateMerge(snap, badMerge); !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
			t.Fatalf("expected ErrWitnessIndependenceViolation merging review+impl, got %v", err)
		}
	}

	// Verify ReasonCodeForError maps every sentinel to a valid frozen ReasonCode.
	sentinels := []error{
		nil,
		revision.ErrInvalidProposal,
		revision.ErrScopeWidened,
		revision.ErrAcceptanceNotPreserved,
		revision.ErrDependencyDroppedWithoutEvidence,
		revision.ErrReviewPolicyWeakened,
		revision.ErrWitnessIndependenceViolation,
		revision.ErrGraphCycle,
		revision.ErrActiveLeaseMutation,
		revision.ErrOperationInFlight,
		revision.ErrBudgetExceeded,
		revision.ErrDuplicatedCharge,
		revision.ErrNotAutoApplicable,
		revision.ErrConflictingWriter,
		revision.ErrStaleGeneration,
		revision.ErrUnaccountedState,
		revision.ErrSpeculationUnsafe,
		revision.ErrSplitNotCostEffective,
		revision.ErrCommitRecoveryFailed,
	}
	for _, err := range sentinels {
		rc := revision.ReasonCodeForError(err)
		if !rc.Valid() {
			t.Fatalf("ReasonCodeForError(%v) returned invalid reason %q", err, rc)
		}
	}
}

func TestScopeAndAcceptancePreservation(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	t.Run("split widens beyond parent owned_paths", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-widen-parent")
		p.Children[0].OwnedPaths = []string{"nectere/internal/turnloop/contract"}
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrScopeWidened) {
			t.Fatalf("expected ErrScopeWidened, got %v", err)
		}
	})

	t.Run("split escapes swarm path envelope", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-escape-env")
		p.Children[0].OwnedPaths = []string{"nectere/internal/swarm/manager.go"}
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrScopeWidened) {
			t.Fatalf("expected ErrScopeWidened, got %v", err)
		}
	})

	t.Run("split path traversal rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-traversal")
		p.Children[0].OwnedPaths = []string{"nectere/internal/turnloop/adapters/../../swarm"}
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrScopeWidened) {
			t.Fatalf("expected ErrScopeWidened, got %v", err)
		}
	})

	t.Run("split drops parent read_only", func(t *testing.T) {
		roState := h.state.Clone()
		roState.Tasks["validate_runtime_adapters"].ReadOnly = true
		roState.Tasks["validate_runtime_adapters"].OwnedPaths = nil
		p := buildRealMatrixSplit(t, roState, "prop-drop-ro")
		p.Children[0].ReadOnly = false
		p.Children[0].OwnedPaths = nil
		_, err := v.ValidateSplitJoinProposal(roState, p)
		if !errors.Is(err, revision.ErrScopeWidened) {
			t.Fatalf("expected ErrScopeWidened, got %v", err)
		}
	})

	t.Run("split overlapping child write paths rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-overlap")
		p.Children[1].OwnedPaths = []string{"nectere/internal/turnloop/adapters/antigravity/sub"}
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, contract.ErrIncompatibleActions) {
			t.Fatalf("expected ErrIncompatibleActions, got %v", err)
		}
	})

	t.Run("split shared mutable output without authorized merge step rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-shared-mutable")
		p.SharedMutableOutput = true
		p.AuthorizedMergeStep = false
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, contract.ErrInvalidDecision) {
			t.Fatalf("expected ErrInvalidDecision, got %v", err)
		}
	})

	t.Run("split drops parent required check", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-drop-check")
		p.Join.RequiredChecks = []string{"go_test_race"} // dropped "contract_parity"
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrAcceptanceNotPreserved) {
			t.Fatalf("expected ErrAcceptanceNotPreserved, got %v", err)
		}
	})

	t.Run("split drops parent acceptance criterion", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-drop-ac")
		p.Join.AcceptanceCriteria = []string{"only shard checks"}
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrAcceptanceNotPreserved) {
			t.Fatalf("expected ErrAcceptanceNotPreserved, got %v", err)
		}
	})

	t.Run("merge drops required check or acceptance criterion or read_only", func(t *testing.T) {
		m1 := buildValidLintMerge(h.state, "merge-drop-chk")
		m1.MergedTask.RequiredChecks = []string{"vet_a"} // dropped vet_b
		if _, err := v.ValidateMergeProposal(h.state, m1); !errors.Is(err, revision.ErrAcceptanceNotPreserved) {
			t.Fatalf("expected ErrAcceptanceNotPreserved, got %v", err)
		}

		m2 := buildValidLintMerge(h.state, "merge-drop-ac")
		m2.MergedTask.AcceptanceCriteria = []string{"lint_a clean"} // dropped lint_b clean
		if _, err := v.ValidateMergeProposal(h.state, m2); !errors.Is(err, revision.ErrAcceptanceNotPreserved) {
			t.Fatalf("expected ErrAcceptanceNotPreserved, got %v", err)
		}

		m3 := buildValidLintMerge(h.state, "merge-drop-ro")
		m3.MergedTask.ReadOnly = false
		if _, err := v.ValidateMergeProposal(h.state, m3); !errors.Is(err, revision.ErrScopeWidened) {
			t.Fatalf("expected ErrScopeWidened, got %v", err)
		}
	})

	t.Run("merge dropping real dependency without evidence rejected vs with evidence accepted", func(t *testing.T) {
		mNoEv := buildValidLintMerge(h.state, "merge-drop-dep-no-ev")
		mNoEv.MergedTask.Deps = nil
		if _, err := v.ValidateMergeProposal(h.state, mNoEv); !errors.Is(err, revision.ErrDependencyDroppedWithoutEvidence) {
			t.Fatalf("expected ErrDependencyDroppedWithoutEvidence, got %v", err)
		}

		mWithEv := buildValidLintMerge(h.state, "merge-drop-dep-with-ev")
		mWithEv.MergedTask.Deps = nil
		mWithEv.DroppedDependencies = []revision.DependencyDropEvidence{
			{
				DroppedTaskName:      "upstream_build",
				Reason:               "lint only inspects static AST without compiled binary",
				EvidenceRef:          contract.EvidenceRef{Kind: "static_audit", RefID: "ast-only-lint", Digest: nex.Hash("ast-only")},
				AuthorizedRevisionID: "auth-rev-01",
			},
		}
		prepared, err := revision.CompileMerge(h.state, mWithEv, v)
		if err != nil {
			t.Fatalf("CompileMerge with explicit dependency drop evidence failed: %v", err)
		}
		res, err := h.coord.Apply(context.Background(), prepared)
		if err != nil {
			t.Fatalf("Apply merge failed: %v", err)
		}
		livePlan, _ := h.goals.View(h.goalID)
		if err := nex.VerifyGoalPlan(livePlan, h.goalID, res.NewPlanHead); err != nil {
			t.Fatalf("VerifyGoalPlan failed: %v", err)
		}
	})
}

func TestJoinsAndCycleDetection(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	t.Run("join missing child slot rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-missing-slot")
		delete(p.Join.ConsumedChildSlots, p.Children[3].Name)
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrInvalidProposal) {
			t.Fatalf("expected ErrInvalidProposal, got %v", err)
		}
	})

	t.Run("join mismatched slot rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-wrong-slot")
		p.Join.ConsumedChildSlots[p.Children[0].Name] = "wrong_slot"
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrInvalidProposal) {
			t.Fatalf("expected ErrInvalidProposal, got %v", err)
		}
	})

	t.Run("join missing downstream required output slot rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-missing-join-out")
		p.Join.OutputSlot = "custom_only" // release_evidence requires "output"
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrInvalidProposal) {
			t.Fatalf("expected ErrInvalidProposal, got %v", err)
		}
	})

	t.Run("cross-child cycle rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-child-cycle")
		p.Children[0].ExtraDeps = []revision.TaskEdge{{TaskName: p.Children[1].Name, Slot: p.Children[1].IsolatedOutputSlot}}
		p.Children[1].ExtraDeps = []revision.TaskEdge{{TaskName: p.Children[0].Name, Slot: p.Children[0].IsolatedOutputSlot}}
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrGraphCycle) || !errors.Is(err, contract.ErrActionDependencyCycle) {
			t.Fatalf("expected ErrGraphCycle wrapping ErrActionDependencyCycle, got %v", err)
		}
	})

	t.Run("split downstream cycle rejected", func(t *testing.T) {
		// release_evidence depends on parent -> rewired to join -> child[0] depends on release_evidence => cycle!
		p := buildRealMatrixSplit(t, h.state, "prop-downstream-cycle")
		p.Children[0].ExtraDeps = []revision.TaskEdge{{TaskName: "release_evidence", Slot: "output"}}
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrGraphCycle) {
			t.Fatalf("expected ErrGraphCycle, got %v", err)
		}
	})

	t.Run("merge cycle A->B->C merging A and C around external B rejected", func(t *testing.T) {
		st := h.state.Clone()
		// Add linear chain validate_runtime_adapters -> release_evidence -> final_signoff
		// Try merging validate_runtime_adapters (A) and final_signoff (C) while release_evidence (B) stays external!
		mCycle := revision.MergeProposal{
			ProposalID: "merge-abc-cycle",
			SwarmID:    st.SwarmID,
			Actor:      coordinatorActor(),
			Preconditions: revision.RevisionPreconditions{
				ExpectedPlanHead: st.PlanHead,
				ExpectedTaskGenerations: map[string]uint64{
					"validate_runtime_adapters": st.Tasks["validate_runtime_adapters"].Generation,
					"final_signoff":             st.Tasks["final_signoff"].Generation,
				},
			},
			SourceTaskNames:          []string{"validate_runtime_adapters", "final_signoff"},
			Reason:                   "attempt illegal merge across intermediate node",
			PreservesAllChecks:       true,
			PreservesProvenanceLinks: true,
			MergedTask: revision.ProposedMergedTask{
				Name:               "merged_ac",
				Kind:               revision.TaskKindImplementation,
				AcceptanceCriteria: []string{"all 4 runtime adapters pass hook conformance", "release signed off"},
				RequiredChecks:     []string{"go_test_race", "contract_parity"},
				OwnedPaths:         []string{"nectere/internal/turnloop/adapters"},
				Outputs:            []string{"output"},
				Deps: []revision.TaskEdge{
					{TaskName: "upstream_build", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
					{TaskName: "release_evidence", Slot: "output", Outcome: nex.TaskAccepted, Required: true},
				},
				Verification: st.Tasks["validate_runtime_adapters"].Verification.Clone(),
			},
		}
		_, err := v.ValidateMergeProposal(st, mCycle)
		if !errors.Is(err, revision.ErrGraphCycle) {
			t.Fatalf("expected ErrGraphCycle for A->B->C merge of A+C, got %v", err)
		}
	})
}

func TestLeaseGenerationAndActiveLeaseProtection(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	t.Run("stale task generation rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-stale-gen")
		p.Preconditions.ExpectedTaskGenerations["validate_runtime_adapters"] = 1 // live is 2
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrStaleGeneration) || !errors.Is(err, contract.ErrStaleTaskGeneration) {
			t.Fatalf("expected ErrStaleGeneration wrapping ErrStaleTaskGeneration, got %v", err)
		}
	})

	t.Run("missing pinned task generation rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-missing-gen")
		p.Preconditions.ExpectedTaskGenerations = nil
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrStaleGeneration) {
			t.Fatalf("expected ErrStaleGeneration when target generation unpinned, got %v", err)
		}
	})

	t.Run("active lease on split parent rejected", func(t *testing.T) {
		st := h.state.Clone()
		st.Tasks["validate_runtime_adapters"].Status = revision.StatusLeased
		st.Tasks["validate_runtime_adapters"].ActiveLease = &revision.ActiveLeaseInfo{
			LeaseID:    "lease-1",
			MemberName: "worker-01",
			MemberRole: contract.RoleWorker,
			Generation: 2,
		}
		p := buildRealMatrixSplit(t, st, "prop-active-parent")
		_, err := v.ValidateSplitJoinProposal(st, p)
		if !errors.Is(err, revision.ErrActiveLeaseMutation) || !errors.Is(err, contract.ErrActiveLeaseRewrite) {
			t.Fatalf("expected ErrActiveLeaseMutation wrapping ErrActiveLeaseRewrite, got %v", err)
		}
	})

	t.Run("rewrites_active_lease flag rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-rewrite-flag")
		p.RewritesActiveLease = true
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrActiveLeaseMutation) {
			t.Fatalf("expected ErrActiveLeaseMutation, got %v", err)
		}
	})

	t.Run("in-flight operation token rejected", func(t *testing.T) {
		st := h.state.Clone()
		st.Tasks["validate_runtime_adapters"].ActiveOperationToken = 99
		p := buildRealMatrixSplit(t, st, "prop-op-token")
		_, err := v.ValidateSplitJoinProposal(st, p)
		if !errors.Is(err, revision.ErrOperationInFlight) || !errors.Is(err, contract.ErrRequestConflict) {
			t.Fatalf("expected ErrOperationInFlight wrapping ErrRequestConflict, got %v", err)
		}
	})

	t.Run("stale workforce or demand or pool rev rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-stale-wf")
		p.Preconditions.ExpectedWorkforceRev = 999
		if _, err := v.ValidateSplitJoinProposal(h.state, p); !errors.Is(err, contract.ErrStaleWorkforceRevision) {
			t.Fatalf("expected ErrStaleWorkforceRevision, got %v", err)
		}
		p = buildRealMatrixSplit(t, h.state, "prop-stale-dem")
		p.Preconditions.ExpectedDemandRev = 999
		if _, err := v.ValidateSplitJoinProposal(h.state, p); !errors.Is(err, contract.ErrStaleDemandRevision) {
			t.Fatalf("expected ErrStaleDemandRevision, got %v", err)
		}
		p = buildRealMatrixSplit(t, h.state, "prop-stale-pool")
		p.Preconditions.ExpectedPoolRev = 999
		if _, err := v.ValidateSplitJoinProposal(h.state, p); !errors.Is(err, contract.ErrStalePoolRevision) {
			t.Fatalf("expected ErrStalePoolRevision, got %v", err)
		}
	})
}

func TestWitnessIndependenceAndReviewPolicy(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	t.Run("lowering witness quorum rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-low-quorum")
		p.Join.Verification.MinWitnessCount = 1
		p.Join.Verification.RequiredWitnesses = []string{"witness-1"}
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrReviewPolicyWeakened) {
			t.Fatalf("expected ErrReviewPolicyWeakened, got %v", err)
		}
	})

	t.Run("weakening block_fast to record rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-weak-dissent")
		p.Join.Verification.DissentPolicy = revision.DissentPolicyRecord
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrReviewPolicyWeakened) {
			t.Fatalf("expected ErrReviewPolicyWeakened, got %v", err)
		}
	})

	t.Run("dropping reproduction method hash rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-drop-repro")
		p.Join.Verification.RequireReproduction = false
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrReviewPolicyWeakened) {
			t.Fatalf("expected ErrReviewPolicyWeakened, got %v", err)
		}
	})

	t.Run("self-witnessing join owner rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-self-witness")
		p.Join.Owner = "witness-1" // witness-1 is in RequiredWitnesses!
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
			t.Fatalf("expected ErrWitnessIndependenceViolation, got %v", err)
		}
	})

	t.Run("coordinator witnessing child swarm rejected", func(t *testing.T) {
		st := h.state.Clone()
		st.Depth = 1
		p := buildRealMatrixSplit(t, st, "prop-coord-child-witness")
		p.Join.Verification.RequiredWitnesses = []string{"coordinator", "witness-1"}
		_, err := v.ValidateSplitJoinProposal(st, p)
		if !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
			t.Fatalf("expected ErrWitnessIndependenceViolation, got %v", err)
		}
	})

	t.Run("attenuated scout or planner or exec witnessing rejected", func(t *testing.T) {
		for _, badWitness := range []string{"scout-1", "planner-1", "exec-1"} {
			p := buildRealMatrixSplit(t, h.state, "prop-bad-w-"+badWitness)
			p.Join.Verification.RequiredWitnesses = []string{"witness-1", badWitness}
			_, err := v.ValidateSplitJoinProposal(h.state, p)
			if !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
				t.Fatalf("expected ErrWitnessIndependenceViolation for %q, got %v", badWitness, err)
			}
		}
	})

	t.Run("worker without can_assign_witnesses cannot change witnesses", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-worker-witness-edit")
		p.Actor = revision.ActorContext{MemberName: "worker-01", Role: contract.RoleWorker}
		p.Join.Verification.RequiredWitnesses = []string{"witness-1", "witness-2", "worker-02"}
		_, err := v.ValidateSplitJoinProposal(h.state, p)
		if !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
			t.Fatalf("expected ErrWitnessIndependenceViolation, got %v", err)
		}
	})

	t.Run("merge review task with impl task rejected", func(t *testing.T) {
		st := h.state.Clone()
		st.Tasks["lint_a"].Kind = revision.TaskKindReview
		m := buildValidLintMerge(st, "merge-review-impl")
		_, err := v.ValidateMergeProposal(st, m)
		if !errors.Is(err, revision.ErrWitnessIndependenceViolation) {
			t.Fatalf("expected ErrWitnessIndependenceViolation, got %v", err)
		}
	})

	t.Run("merge converting verifier into implementer rejected", func(t *testing.T) {
		m := buildValidLintMerge(h.state, "merge-verifier-impl")
		m.MergedTask.AssignedMember = "witness-1" // RoleVerifier assigned to TaskKindImplementation!
		_, err := v.ValidateMergeProposal(h.state, m)
		if !errors.Is(err, revision.ErrWitnessIndependenceViolation) && !errors.Is(err, contract.ErrAuthorityDenied) {
			t.Fatalf("expected witness independence / authority error, got %v", err)
		}
	})
}

func TestBudgetDuplicatedChargesAndAuthorityRejection(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	t.Run("budget exhausted rejected", func(t *testing.T) {
		st := h.state.Clone()
		st.Budget.TotalUnits = 220
		st.Budget.SpentUnits = 200
		st.Budget.ReservedUnits = 10 // remaining = 10, delta = 40
		p := buildRealMatrixSplit(t, st, "prop-over-budget")
		_, err := v.ValidateSplitJoinProposal(st, p)
		if !errors.Is(err, revision.ErrBudgetExceeded) || !errors.Is(err, contract.ErrAuthorityDenied) {
			t.Fatalf("expected ErrBudgetExceeded wrapping ErrAuthorityDenied, got %v", err)
		}
	})

	t.Run("duplicated charge rejected when proposal already charged or parent cost double-charged", func(t *testing.T) {
		st := h.state.Clone()
		st.Budget.ChargedActionIDs["prop-dup-id"] = 40
		p := buildRealMatrixSplit(t, st, "prop-dup-id")
		if _, err := v.ValidateSplitJoinProposal(st, p); !errors.Is(err, revision.ErrDuplicatedCharge) {
			t.Fatalf("expected ErrDuplicatedCharge for repeated proposal_id, got %v", err)
		}

		pDouble := buildRealMatrixSplit(t, h.state, "prop-double-parent")
		pDouble.BudgetDeltaUnits = 440 // forgot to credit superseded 400-unit parent!
		if _, err := v.ValidateSplitJoinProposal(h.state, pDouble); !errors.Is(err, revision.ErrDuplicatedCharge) {
			t.Fatalf("expected ErrDuplicatedCharge when parent cost double-charged, got %v", err)
		}
	})

	t.Run("exceeding single-revision cap downgrades to proposal_only and Apply refuses without approval", func(t *testing.T) {
		st := h.state.Clone()
		st.Budget.MaxSingleRevisionUnits = 20 // delta=40 <= remaining(800), > cap(20)
		p := buildRealMatrixSplit(t, st, "prop-over-cap")
		prepared, err := revision.CompileSplitJoin(st, p, v)
		if err != nil {
			t.Fatalf("CompileSplitJoin over-cap should downgrade to proposal_only, got err: %v", err)
		}
		if prepared.Authority.Mode != contract.AuthorityProposalOnly || prepared.CanAutoApply() {
			t.Fatalf("expected AuthorityProposalOnly, got %+v", prepared.Authority)
		}
		if len(prepared.Actions) != 1 || prepared.Actions[0].Kind != contract.ActionEmitProposal {
			t.Fatalf("expected ActionEmitProposal, got %+v", prepared.Actions)
		}
		if _, err := h.coord.Apply(context.Background(), prepared); !errors.Is(err, revision.ErrNotAutoApplicable) {
			t.Fatalf("expected ErrNotAutoApplicable on Apply without approval, got %v", err)
		}

		// Forged digest approval rejected.
		pForged := p
		pForged.Actor.Approval = &revision.ApprovalAttestation{
			ApprovalID:     "appr-forged",
			ApprovedBy:     "human-lead",
			ProposalDigest: nex.Hash("wrong-digest"),
			ApprovedAt:     time.Now().UTC(),
		}
		if _, err := revision.CompileSplitJoin(st, pForged, v); !errors.Is(err, contract.ErrAuthorityDenied) {
			t.Fatalf("expected ErrAuthorityDenied on forged approval digest, got %v", err)
		}

		// Matching explicit approval upgrades coordinator to auto_apply and succeeds!
		dig, _ := p.ProposalDigest()
		pApproved := p
		pApproved.Actor.Approval = &revision.ApprovalAttestation{
			ApprovalID:     "appr-valid-01",
			ApprovedBy:     "human-lead",
			ProposalDigest: dig,
			ApprovedAt:     time.Now().UTC(),
		}
		// Seed projection store with capped-budget state so Apply sees matching digest.
		h2 := newTestHarness(t)
		h2.state.Budget.MaxSingleRevisionUnits = 20
		h2.proj = revision.NewInMemoryProjectionStore(h2.state)
		h2.coord, _ = revision.NewCommitCoordinator(revision.CommitCoordinatorConfig{
			PlanStore:       revision.NewNexumGoalStoreAdapter(h2.goals),
			Signer:          h2.signer,
			ProjectionStore: h2.proj,
			Journal:         revision.NewInMemoryCommitJournal(),
		})
		pApproved2 := buildRealMatrixSplit(t, h2.state, "prop-over-cap-ok")
		dig2, _ := pApproved2.ProposalDigest()
		pApproved2.Actor.Approval = &revision.ApprovalAttestation{
			ApprovalID:     "appr-valid-02",
			ApprovedBy:     "human-lead",
			ProposalDigest: dig2,
			ApprovedAt:     time.Now().UTC(),
		}
		prepOK, err := revision.CompileSplitJoin(h2.state, pApproved2, v)
		if err != nil {
			t.Fatalf("CompileSplitJoin with valid approval failed: %v", err)
		}
		if !prepOK.CanAutoApply() {
			t.Fatalf("expected approved coordinator proposal to be applicable")
		}
		if _, err := h2.coord.Apply(context.Background(), prepOK); err != nil {
			t.Fatalf("Apply approved proposal failed: %v", err)
		}
	})

	t.Run("non-coordinator actors cannot self-authorize apply", func(t *testing.T) {
		for _, actor := range []revision.ActorContext{
			{MemberName: "worker-01", Role: contract.RoleWorker},
			{MemberName: "witness-1", Role: contract.RoleVerifier},
			{MemberName: "exec-1", Role: contract.RoleExec},
		} {
			p := buildRealMatrixSplit(t, h.state, "prop-noncoord-"+string(actor.Role))
			p.Actor = actor
			prepared, err := revision.CompileSplitJoin(h.state, p, v)
			if err != nil {
				t.Fatalf("non-coordinator %s compile should produce proposal_only, got: %v", actor.Role, err)
			}
			if prepared.Authority.Mode != contract.AuthorityProposalOnly || prepared.CanAutoApply() {
				t.Fatalf("non-coordinator %s must NEVER auto-apply", actor.Role)
			}
			if _, err := h.coord.Apply(context.Background(), prepared); !errors.Is(err, revision.ErrNotAutoApplicable) {
				t.Fatalf("Apply for non-coordinator %s must reject with ErrNotAutoApplicable, got %v", actor.Role, err)
			}
		}
	})

	t.Run("unsafe speculation rejected", func(t *testing.T) {
		p := buildRealMatrixSplit(t, h.state, "prop-unsafe-spec")
		p.Speculation = &contract.SpeculationSpec{
			GroupID:                  "spec-1",
			BudgetLimitUnits:         100,
			Hypothesis:               "fast path",
			EvidenceTarget:           "benchmark",
			StopRule:                 "first winner",
			SafeCancellation:         true,
			DuplicateExternalEffects: true,
		}
		if _, err := v.ValidateSplitJoinProposal(h.state, p); !errors.Is(err, revision.ErrSpeculationUnsafe) {
			t.Fatalf("expected ErrSpeculationUnsafe, got %v", err)
		}
	})
}

func TestConsolidationFullAndRejection(t *testing.T) {
	h := newTestHarness(t)
	v := revision.NewValidator(revision.ValidatorConfig{})

	// Add a speculative task + active safe-handoff task + unsettled artifact on worker-02.
	specBranch := &revision.TaskNode{
		Name:             "spec_branch_b",
		Kind:             revision.TaskKindSpeculation,
		Status:           revision.StatusLeased,
		SpeculativeGroup: "spec-grp-1",
		Generation:       1,
		ActiveLease: &revision.ActiveLeaseInfo{
			LeaseID:        "lease-spec-b",
			MemberName:     "worker-02",
			MemberRole:     contract.RoleWorker,
			Generation:     1,
			SafeYieldPoint: true,
		},
	}
	handoffTask := &revision.TaskNode{
		Name:       "draft_notes",
		Kind:       revision.TaskKindImplementation,
		Status:     revision.StatusLeased,
		Generation: 3,
		ActiveLease: &revision.ActiveLeaseInfo{
			LeaseID:          "lease-draft",
			MemberName:       "worker-02",
			MemberRole:       contract.RoleWorker,
			Generation:       3,
			SafeHandoffPoint: true,
		},
	}
	h.state.Tasks[specBranch.Name] = specBranch
	h.state.Tasks[handoffTask.Name] = handoffTask
	h.state.TaskOrder = append(h.state.TaskOrder, specBranch.Name, handoffTask.Name)
	h.state.Members["worker-02"].ActiveTasks = []string{"spec_branch_b", "draft_notes"}
	h.state.Members["worker-02"].UnsettledArtifacts = []string{"art-draft-1"}
	h.state.Members["worker-02"].PendingHandoffs = []string{"ho-draft-1"}
	h.state.ActiveSpeculations = map[string]contract.SpeculationSpec{
		"spec-grp-1": {
			GroupID:          "spec-grp-1",
			BudgetLimitUnits: 50,
			Hypothesis:       "alt lint strategy",
			EvidenceTarget:   "lint delta",
			StopRule:         "drain on consolidation",
			SafeCancellation: true,
		},
	}

	// Re-seed projection store with updated state.
	h.proj = revision.NewInMemoryProjectionStore(h.state)
	h.coord, _ = revision.NewCommitCoordinator(revision.CommitCoordinatorConfig{
		PlanStore:       revision.NewNexumGoalStoreAdapter(h.goals),
		Signer:          h.signer,
		ProjectionStore: h.proj,
		Journal:         revision.NewInMemoryCommitJournal(),
	})

	merge := buildValidLintMerge(h.state, "merge-in-cons")
	merge.MergedTask.AssignedMember = "worker-01" // worker-02 is retiring!
	cons := revision.ConsolidationProposal{
		ProposalID: "cons-full-01",
		SwarmID:    h.state.SwarmID,
		Actor:      coordinatorActor(),
		Preconditions: revision.RevisionPreconditions{
			ExpectedPlanHead:      h.state.PlanHead,
			ExpectedPlanHeight:    h.state.PlanHeight,
			ExpectedSteeringEpoch: h.state.SteeringEpoch,
		},
		Reason: "consolidate redundant lint tasks, preserve intermediate artifact, hand off draft_notes, drain speculation, retire worker-02 without changing target_slots",
		Merges: []revision.MergeProposal{merge},
		PreservedArtifacts: []revision.PreservedArtifact{
			{
				ArtifactID:      "art-draft-1",
				SourceTaskName:  "draft_notes",
				Slot:            "checkpoint",
				SHA256Digest:    nex.Hash("draft-artifact-bytes"),
				BoundToTaskName: "lint_all_adapters",
			},
		},
		Handoffs: []revision.SafeHandoffSpec{
			{
				HandoffID:         "ho-draft-1",
				FromTaskName:      "draft_notes",
				FromMember:        "worker-02",
				FromGeneration:    3,
				ToTaskName:        "lint_all_adapters",
				ToMember:          "worker-01",
				CheckpointDigest:  nex.Hash("draft-checkpoint"),
				SafePointVerified: true,
			},
		},
		SpeculativeDrains: []revision.SpeculativeDrain{
			{
				GroupID:                    "spec-grp-1",
				CancelTaskNames:            []string{"spec_branch_b"},
				NoDuplicateExternalEffects: true,
			},
		},
		Retirements: []revision.MemberRetirement{
			{
				MemberName:           "worker-02",
				Reason:               "consolidated onto worker-01",
				PreservedArtifactIDs: []string{"art-draft-1"},
				HandoffIDs:           []string{"ho-draft-1"},
				ChangesTargetSlots:   false,
			},
		},
	}

	// Reject unaccounted unsettled artifact when omitted.
	badCons := cons
	badCons.PreservedArtifacts = nil
	if _, err := v.ValidateConsolidationProposal(h.state, badCons); !errors.Is(err, revision.ErrUnaccountedState) {
		t.Fatalf("expected ErrUnaccountedState when unsettled artifact omitted, got %v", err)
	}

	// Reject unverified handoff mid-flight.
	badHandoff := cons
	badHandoff.Handoffs = []revision.SafeHandoffSpec{cons.Handoffs[0]}
	badHandoff.Handoffs[0].SafePointVerified = false
	if _, err := v.ValidateConsolidationProposal(h.state, badHandoff); !errors.Is(err, revision.ErrActiveLeaseMutation) {
		t.Fatalf("expected ErrActiveLeaseMutation on unverified handoff, got %v", err)
	}

	// Reject changing target_slots when retirement sets ChangesTargetSlots=false.
	badSlots := cons
	newSlots := 4
	badSlots.TargetSlotsAfter = &newSlots
	if _, err := v.ValidateConsolidationProposal(h.state, badSlots); !errors.Is(err, revision.ErrInvalidProposal) {
		t.Fatalf("expected ErrInvalidProposal when target_slots changes without flag, got %v", err)
	}

	// Compile & apply full valid consolidation cleanly!
	prepared, err := revision.CompileConsolidation(h.state, cons, v)
	if err != nil {
		t.Fatalf("CompileConsolidation: %v", err)
	}
	res, err := h.coord.Apply(context.Background(), prepared)
	if err != nil {
		t.Fatalf("Apply consolidation: %v", err)
	}
	livePlan, _ := h.goals.View(h.goalID)
	if err := nex.VerifyGoalPlan(livePlan, h.goalID, res.NewPlanHead); err != nil {
		t.Fatalf("VerifyGoalPlan after consolidation: %v", err)
	}

	post, _ := h.proj.LoadGraphState(context.Background(), h.state.SwarmID)
	if post.TargetSlots != h.state.TargetSlots {
		t.Fatalf("expected TargetSlots unchanged (%d), got %d", h.state.TargetSlots, post.TargetSlots)
	}
	if post.Members["worker-02"].State != "retired" {
		t.Fatalf("expected worker-02 retired, got %q", post.Members["worker-02"].State)
	}
	if post.Tasks["spec_branch_b"].Status != revision.StatusCancelled {
		t.Fatalf("expected spec_branch_b cancelled, got %q", post.Tasks["spec_branch_b"].Status)
	}
	mergedTask := post.Tasks["lint_all_adapters"]
	if mergedTask == nil || len(mergedTask.PreservedArtifacts) != 1 || mergedTask.PreservedArtifacts[0].ArtifactID != "art-draft-1" {
		t.Fatalf("expected exactly 1 preserved artifact bound to lint_all_adapters, got %+v", mergedTask)
	}
	if post.Tasks["lint_report"].Deps[0].TaskName != "lint_all_adapters" || len(post.Tasks["lint_report"].Deps) != 1 {
		t.Fatalf("expected lint_report rewired and deduplicated to lint_all_adapters, got %+v", post.Tasks["lint_report"].Deps)
	}
}

func TestNoSwarmOrCgoImportCycle(t *testing.T) {
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	forbidden := []string{"internal/swarm", "database/sql", "sqlite", "unsafe", `"C"`}
	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", name, err)
		}
		checked++
		for _, imp := range f.Imports {
			path := imp.Path.Value
			for _, bad := range forbidden {
				if strings.Contains(path, bad) {
					t.Fatalf("file %s imports forbidden package %s (matched %s)", name, path, bad)
				}
			}
		}
	}
	if checked < 5 {
		t.Fatalf("expected >=5 production Go files checked, got %d", checked)
	}
	// Sanity-check ActionID prefixes are distinct from sibling packages.
	prefixes := []string{revision.ActionPrefixSplit, revision.ActionPrefixMerge, revision.ActionPrefixConsolidate, revision.ActionPrefixPropose}
	for _, p := range prefixes {
		if !strings.HasPrefix(p, "rev:") {
			t.Fatalf("unexpected prefix %q", p)
		}
	}
	if slices.Contains(prefixes, "collective-") || slices.Contains(prefixes, "elastic-") {
		t.Fatalf("prefix collision")
	}
}
