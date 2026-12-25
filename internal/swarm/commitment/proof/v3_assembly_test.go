package proof

import (
	"errors"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func testCausalIdentity(t *testing.T, id string) (nex.Identity, nex.Public) {
	t.Helper()
	priv, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity(%s): %v", id, err)
	}
	pub, err := priv.Public()
	if err != nil {
		t.Fatalf("pub(%s): %v", id, err)
	}
	return priv, pub
}

func TestNormalizeConsensusMode(t *testing.T) {
	t.Parallel()
	cases := []struct {
		raw     string
		want    string
		wantErr bool
	}{
		{"", model.ConsensusModeSingle, false},
		{"  single ", model.ConsensusModeSingle, false},
		{"majority", model.ConsensusModeMajority, false},
		{"raft_majority", model.ConsensusModeMajority, false},
		{"RAFT", model.ConsensusModeMajority, false},
		{"bft", model.ConsensusModeBFT, false},
		{"HotStuff", model.ConsensusModeBFT, false},
		{"unknown-mode", "", true},
	}
	for _, tc := range cases {
		got, err := NormalizeConsensusMode(tc.raw)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("NormalizeConsensusMode(%q): expected error, got %q", tc.raw, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("NormalizeConsensusMode(%q): got (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
		}
	}
}

func TestSnapshotHasV3Artifacts(t *testing.T) {
	t.Parallel()
	if SnapshotHasV3Artifacts(nil) {
		t.Fatal("nil snapshot must not report v3 artifacts")
	}
	base := &model.SwarmSnapshot{
		ConsensusMode: model.ConsensusModeSingle,
		Tasks: map[string]*model.TaskRecord{
			"t1": {Name: "t1"},
		},
		Accords: map[string]*model.AccordRecord{
			"g1": {GateID: "g1", Privacy: nex.BallotPrivacyPublic},
		},
	}
	if SnapshotHasV3Artifacts(base) {
		t.Fatal("baseline single-consensus snapshot without v3 fields must not report v3 artifacts")
	}

	checks := []struct {
		name string
		snap *model.SwarmSnapshot
	}{
		{"protocol_v3", &model.SwarmSnapshot{ProtocolVersion: model.ProtocolVersionV3}},
		{"sharded_goal_store", &model.SwarmSnapshot{GoalStoreMode: GoalStoreModeSharded}},
		{"bft_consensus", &model.SwarmSnapshot{ConsensusMode: model.ConsensusModeBFT}},
		{"epoch_height", &model.SwarmSnapshot{EpochHeight: 1}},
		{"task_protocol_v3", &model.SwarmSnapshot{Tasks: map[string]*model.TaskRecord{"t1": {ProtocolVersion: model.ProtocolVersionV3}}}},
		{"task_streaming_root", &model.SwarmSnapshot{Tasks: map[string]*model.TaskRecord{"t1": {StreamingRootDigest: "abc"}}}},
		{"task_streaming_artifact", &model.SwarmSnapshot{Tasks: map[string]*model.TaskRecord{"t1": {Artifacts: map[string]nex.ArtifactRef{"streaming_report": {Digest: "abc"}}}}}},
		{"sealed_v3_accord", &model.SwarmSnapshot{Accords: map[string]*model.AccordRecord{"g1": {Privacy: BallotPrivacyTwoPhaseSealed}}}},
		{"threshold_v3_accord", &model.SwarmSnapshot{Accords: map[string]*model.AccordRecord{"g1": {Privacy: BallotPrivacyThresholdPaillier}}}},
	}
	for _, tc := range checks {
		if !SnapshotHasV3Artifacts(tc.snap) {
			t.Fatalf("%s: expected SnapshotHasV3Artifacts=true", tc.name)
		}
	}
}

func TestExtractCausalSoDInputsDeterministicAndPolicies(t *testing.T) {
	t.Parallel()
	snap := &model.SwarmSnapshot{
		Members: map[string]*model.MemberRecord{
			"w1": {Name: "w1", PublicID: "pub-w1"},
		},
		TaskOrder: []string{"t_skip", "t_parent", "t_child"},
		Tasks: map[string]*model.TaskRecord{
			"t_skip": {Name: "t_skip"},
			"t_parent": {
				Name:          "t_parent",
				CausalStageID: "stage-parent",
				Assignee:      "w1",
				Generation:    0,
				Artifacts: map[string]nex.ArtifactRef{
					"z_slot": {Digest: "digest-z"},
					"a_slot": {Digest: "digest-a"},
				},
			},
			"t_child": {
				Name:          "t_child",
				Assignee:      "w1",
				Generation:    2,
				DissentPolicy: "record",
				PendingDeps:   []model.PendingTaskDep{{TaskName: "t_parent"}},
				Reviews: []model.ReviewRecord{
					{Witness: "v1", WitnessID: "pub-v1", Dissent: false},
					{Witness: "v2", Dissent: true},
					{Witness: "v3", WitnessID: "pub-v3", Dissent: true, ReviewSeverity: nex.SeverityMajor},
				},
			},
		},
	}

	stages := ExtractCausalSoDInputs(snap)
	if len(stages) != 2 {
		t.Fatalf("expected 2 stages (skipping empty t_skip), got %d", len(stages))
	}
	if stages[0].Event.StageID != "stage-parent" || stages[0].Event.Generation != 1 || stages[0].Event.ArtifactLineageID != "digest-a" {
		t.Fatalf("unexpected parent stage event: %+v", stages[0].Event)
	}
	child := stages[1]
	if child.Event.StageID != "t_child" || child.Event.Generation != 2 || len(child.Event.ParentStageIDs) != 1 || child.Event.ParentStageIDs[0] != "stage-parent" {
		t.Fatalf("unexpected child stage event: %+v", child.Event)
	}
	if len(child.Reviews) != 3 {
		t.Fatalf("expected 3 reviews, got %d", len(child.Reviews))
	}
	// Approve defaults to advisory; record policy disables BlockOnCritical for non-blocking severities.
	if child.Reviews[0].WitnessRef != "pub-v1" || !child.Reviews[0].Approve || child.Reviews[0].Severity != nex.SeverityAdvisory || child.Reviews[0].Policy.BlockOnCritical {
		t.Fatalf("unexpected review[0]: %+v", child.Reviews[0])
	}
	// Dissent with empty severity defaults to blocking and keeps BlockOnCritical=true.
	if child.Reviews[1].WitnessRef != "v2" || child.Reviews[1].Approve || child.Reviews[1].Severity != nex.SeverityBlocking || !child.Reviews[1].Policy.BlockOnCritical {
		t.Fatalf("unexpected review[1]: %+v", child.Reviews[1])
	}
	// Explicit non-blocking dissent under record policy disables BlockOnCritical.
	if child.Reviews[2].WitnessRef != "pub-v3" || child.Reviews[2].Approve || child.Reviews[2].Severity != nex.SeverityMajor || child.Reviews[2].Policy.BlockOnCritical {
		t.Fatalf("unexpected review[2]: %+v", child.Reviews[2])
	}
}

func TestExtractCausalSoDInputs_OutOfOrderDepsAndSkippedParents(t *testing.T) {
	t.Parallel()
	_, w1Pub := testCausalIdentity(t, "w1")
	_, w2Pub := testCausalIdentity(t, "w2")
	_, v1Pub := testCausalIdentity(t, "v1")

	snap := &model.SwarmSnapshot{
		Members: map[string]*model.MemberRecord{
			"w1": {Name: "w1", PublicID: w1Pub.ID(), ModelFamily: "family-a"},
			"w2": {Name: "w2", PublicID: w2Pub.ID(), ModelFamily: "family-b"},
			"v1": {Name: "v1", PublicID: v1Pub.ID(), ModelFamily: "family-c"},
		},
		// t_earlier appears BEFORE t_newer_v2 in TaskOrder, yet depends on BOTH t_newer_v2 and t_skipped.
		TaskOrder: []string{"t_skipped", "t_earlier", "t_root", "t_newer_v2"},
		Tasks: map[string]*model.TaskRecord{
			"t_skipped": {Name: "t_skipped"},
			"t_earlier": {
				Name:          "t_earlier",
				CausalStageID: "stage-earlier",
				Assignee:      "w1",
				Generation:    1,
				PendingDeps: []model.PendingTaskDep{
					{TaskName: "t_skipped", OnSkip: "continue"},
					{TaskName: "t_nonexistent"},
					{TaskName: "t_newer_v2"},
					{TaskName: "t_newer_v2"}, // duplicate dep must be deduplicated
				},
				Reviews: []model.ReviewRecord{
					{Witness: "v1", WitnessID: v1Pub.ID(), Dissent: false, ReviewSeverity: nex.SeverityAdvisory},
				},
			},
			"t_root": {
				Name:          "t_root",
				CausalStageID: "stage-root",
				Assignee:      "w2",
				Generation:    1,
				PendingDeps:   []model.PendingTaskDep{{TaskName: "t_skipped"}},
				Reviews: []model.ReviewRecord{
					{Witness: "v1", WitnessID: v1Pub.ID(), Dissent: false, ReviewSeverity: nex.SeverityAdvisory},
				},
			},
			"t_newer_v2": {
				Name:          "t_newer_v2",
				CausalStageID: "stage-newer-v2",
				Assignee:      "w2",
				Generation:    1,
				PendingDeps:   []model.PendingTaskDep{{TaskName: "t_root"}},
				Reviews: []model.ReviewRecord{
					{Witness: "v1", WitnessID: v1Pub.ID(), Dissent: false, ReviewSeverity: nex.SeverityAdvisory},
				},
			},
		},
	}

	stages := ExtractCausalSoDInputs(snap)
	if len(stages) != 3 {
		t.Fatalf("expected 3 emitted stages (omitting t_skipped), got %d", len(stages))
	}
	// Topological order with TaskOrder tie-break: t_root -> t_newer_v2 -> t_earlier.
	wantOrder := []string{"stage-root", "stage-newer-v2", "stage-earlier"}
	for i, wantID := range wantOrder {
		if stages[i].Event.StageID != wantID {
			t.Fatalf("stage[%d].StageID = %q, want %q (order=%+v)", i, stages[i].Event.StageID, wantID, stages)
		}
	}
	if len(stages[0].Event.ParentStageIDs) != 0 {
		t.Fatalf("expected skipped parent filtered out of t_root, got %v", stages[0].Event.ParentStageIDs)
	}
	if len(stages[2].Event.ParentStageIDs) != 1 || stages[2].Event.ParentStageIDs[0] != "stage-newer-v2" {
		t.Fatalf("expected t_earlier ParentStageIDs=[stage-newer-v2] (skipped/missing/dup filtered), got %v", stages[2].Event.ParentStageIDs)
	}

	// Verify full nex.CausalSoDGraph compilation + offline proof verification succeeds.
	g := nex.NewEmptyCausalSoDGraph()
	for _, a := range []nex.ActorIdentity{
		{ID: w1Pub.ID(), PubKey: w1Pub.Signing, ModelFamily: "family-a"},
		{ID: w2Pub.ID(), PubKey: w2Pub.Signing, ModelFamily: "family-b"},
		{ID: v1Pub.ID(), PubKey: v1Pub.Signing, ModelFamily: "family-c"},
	} {
		if err := g.RegisterActor(a); err != nil {
			t.Fatalf("RegisterActor: %v", err)
		}
	}
	for _, st := range stages {
		if err := g.AddStage(st.Event); err != nil {
			t.Fatalf("AddStage(%s): %v", st.Event.StageID, err)
		}
	}
	for _, st := range stages {
		for _, rv := range st.Reviews {
			if err := g.AdmitStageAction(st.Event.StageID, rv.WitnessRef, nex.StageRoleReviewer); err != nil {
				t.Fatalf("AdmitStageAction(%s): %v", st.Event.StageID, err)
			}
		}
	}
	bundle, err := g.ExportProofBundle()
	if err != nil {
		t.Fatalf("ExportProofBundle: %v", err)
	}
	if err := nex.VerifyCausalSoDProof(bundle); err != nil {
		t.Fatalf("VerifyCausalSoDProof failed: %v", err)
	}

	// Cycles between emitted tasks must remain preserved so VerifyCausalSoDProof catches them.
	cycSnap := &model.SwarmSnapshot{
		Members: snap.Members,
		TaskOrder: []string{"t_a", "t_b"},
		Tasks: map[string]*model.TaskRecord{
			"t_a": {Name: "t_a", Assignee: "w1", PendingDeps: []model.PendingTaskDep{{TaskName: "t_b"}}},
			"t_b": {Name: "t_b", Assignee: "w2", PendingDeps: []model.PendingTaskDep{{TaskName: "t_a"}}},
		},
	}
	cycStages := ExtractCausalSoDInputs(cycSnap)
	if len(cycStages) != 2 {
		t.Fatalf("expected cycle stages preserved for validator, got %d", len(cycStages))
	}
}

func TestAssembleV3WitnessReviewSpecPlan(t *testing.T) {
	t.Parallel()
	id1, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	id2, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	id3, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	id4, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub1, _ := id1.Public()
	pub2, _ := id2.Public()
	pub3, _ := id3.Public()
	pub4, _ := id4.Public()

	plan := AssembleV3WitnessReviewSpecPlan(V3WitnessReviewSpecInput{
		WitnessPub:    pub1,
		WorkerPub:     pub2,
		WorkerPubID:   pub2.ID(),
		CoordPub:      pub3,
		WitnessPubs:   map[string]nex.Public{"v1": pub1},
		ReqWitnesses:  []string{"v1"},
		DissentPolicy: "record",
		Dissent:       false,
		Severity:      nex.SeverityMajor,
	})
	if len(plan.Participants) != 3 {
		t.Fatalf("expected 3 deduplicated participants, got %d", len(plan.Participants))
	}
	if len(plan.Deciders) != 1 || plan.Deciders[0] != pub3.ID() {
		t.Fatalf("expected CoordPub decider fallback %q when DeciderPub omitted, got %v", pub3.ID(), plan.Deciders)
	}
	if len(plan.WitnessIDs) != 1 || plan.WitnessIDs[0] != pub1.ID() {
		t.Fatalf("unexpected witness IDs: %v", plan.WitnessIDs)
	}
	if plan.Quorum.RequiredM != 1 || plan.Quorum.TotalN != 1 {
		t.Fatalf("unexpected quorum: %+v", plan.Quorum)
	}
	if plan.Policy.MaxAllowedMajor != 1 || plan.Policy.BlockOnCritical {
		t.Fatalf("expected relaxed policy for record + major, got %+v", plan.Policy)
	}
	if plan.EffectiveSeverity != nex.SeverityMajor {
		t.Fatalf("unexpected effective severity: %q", plan.EffectiveSeverity)
	}

	blockingPlan := AssembleV3WitnessReviewSpecPlan(V3WitnessReviewSpecInput{
		WitnessPub:    pub1,
		WorkerPub:     pub2,
		WorkerPubID:   pub2.ID(),
		CoordPub:      pub3,
		DissentPolicy: "record",
		Dissent:       true,
		Severity:      nex.SeverityCritical,
	})
	if !blockingPlan.Policy.BlockOnCritical || blockingPlan.Policy.MaxAllowedMajor != 0 {
		t.Fatalf("expected strict policy for critical severity, got %+v", blockingPlan.Policy)
	}
	if len(blockingPlan.WitnessIDs) != 1 || blockingPlan.WitnessIDs[0] != pub1.ID() {
		t.Fatalf("expected caller witness appended when ReqWitnesses empty, got %v", blockingPlan.WitnessIDs)
	}

	childPlan := AssembleV3WitnessReviewSpecPlan(V3WitnessReviewSpecInput{
		WitnessPub:   pub1,
		WorkerPub:    pub2,
		WorkerPubID:  pub2.ID(),
		CoordPub:     pub3,
		DeciderPub:   pub4,
		WitnessPubs:  map[string]nex.Public{"v1": pub1},
		ReqWitnesses: []string{"v1"},
	})
	if len(childPlan.Deciders) != 1 || childPlan.Deciders[0] != pub4.ID() {
		t.Fatalf("expected explicit DeciderPub %q in Deciders instead of CoordPub %q, got %v", pub4.ID(), pub3.ID(), childPlan.Deciders)
	}
	if len(childPlan.Participants) != 4 {
		t.Fatalf("expected 4 deduplicated participants including DeciderPub, got %d", len(childPlan.Participants))
	}
	hasDeciderPart := false
	for _, part := range childPlan.Participants {
		if part.ID() == pub4.ID() {
			hasDeciderPart = true
			break
		}
	}
	if !hasDeciderPart {
		t.Fatalf("expected DeciderPub %q in Participants %+v", pub4.ID(), childPlan.Participants)
	}

	sameDeciderPlan := AssembleV3WitnessReviewSpecPlan(V3WitnessReviewSpecInput{
		WitnessPub:  pub1,
		WorkerPub:   pub2,
		WorkerPubID: pub2.ID(),
		CoordPub:    pub3,
		DeciderPub:  pub3,
	})
	if len(sameDeciderPlan.Deciders) != 1 || sameDeciderPlan.Deciders[0] != pub3.ID() || len(sameDeciderPlan.Participants) != 3 {
		t.Fatalf("expected DeciderPub==CoordPub to deduplicate to 3 participants, got deciders=%v parts=%d", sameDeciderPlan.Deciders, len(sameDeciderPlan.Participants))
	}
}

func TestAssembleV3ProofReportActiveAndFailures(t *testing.T) {
	t.Parallel()
	snap := &model.SwarmSnapshot{
		SwarmID:         "sw-proof-1",
		ProtocolVersion: model.ProtocolVersionV3,
		GoalStoreMode:   GoalStoreModeSharded,
		ConsensusMode:   model.ConsensusModeBFT,
		TaskOrder:       []string{"t1"},
		Tasks: map[string]*model.TaskRecord{
			"t1": {Name: "t1", TaskID: "tid-1", ProtocolVersion: model.ProtocolVersionV3, StreamingRootDigest: "root-old", StreamingChunks: 2, EpochHeight: 4},
		},
		Accords: map[string]*model.AccordRecord{
			"g_sealed": {GateID: "g_sealed", Privacy: BallotPrivacyTwoPhaseSealed},
			"g_thresh": {GateID: "g_thresh", Privacy: BallotPrivacyThresholdPaillier, ThresholdT: 2},
		},
	}
	rep := &model.SwarmProofReport{
		SwarmID:     "sw-proof-1",
		AllVerified: true,
		Items: []model.ProofVerificationItem{
			{Kind: "accord_bundle", Name: "g_sealed", Verified: true},
			{Kind: "accord_bundle", Name: "g_thresh", Verified: true},
		},
		TotalChecked: 2,
		Children: []*model.SwarmProofReport{
			{SwarmID: "sw-child-fail", AllVerified: false},
		},
	}

	AssembleV3ProofReport(rep, V3ProofReportEnrichment{
		SwarmID:  "sw-proof-1",
		Snapshot: snap,
		StoreStats: &model.SwarmStoreStats{
			GoalStoreMode: GoalStoreModeSharded,
			ShardCount:    8,
			ConsensusMode: model.ConsensusModeBFT,
		},
		StreamingReports: []StreamingReportProofInput{
			{
				TaskName:            "t1",
				TaskID:              "tid-1",
				StreamingRootDigest: "root-old",
				StreamingChunks:     2,
				EpochHeight:         4,
				SealedRootDigest:    "root-sealed",
				Report:              &nex.StreamingWorkReport{TaskID: "tid-1", SealedRootDigest: "root-sealed"},
			},
		},
		CausalSoD: &CausalSoDProofInput{
			Bundle:     nex.CausalSoDProofBundle{Stages: []nex.StageArtifactEvent{{StageID: "t1"}}},
			BundleJSON: []byte(`{"stages":1}`),
		},
		ProtocolTranscripts: []ProtocolV3TranscriptProofInput{
			{Nonce: "n1", ProtocolID: "proto-1", StageCount: 1},
		},
		EpochChain: &EpochChainProofInput{
			ClusterID:       "sw-proof-1-authority",
			Mode:            nex.QuorumBFT,
			Height:          4,
			HeadHash:        "head-4",
			StateRoot:       "state-4",
			CheckpointCount: 2,
			StatusJSON:      []byte(`{"height":4}`),
		},
		IncludeRawJSON: true,
	})

	if rep.Items[0].Kind != "two_phase_sealed_accord" || rep.Items[0].ProtocolVersion != model.ProtocolVersionV3 {
		t.Fatalf("expected accord_bundle upgraded to two_phase_sealed_accord, got %+v", rep.Items[0])
	}
	if rep.Items[1].Kind != "two_phase_threshold_accord" || rep.Items[1].ProtocolVersion != model.ProtocolVersionV3 {
		t.Fatalf("expected accord_bundle upgraded to two_phase_threshold_accord, got %+v", rep.Items[1])
	}
	if !rep.CausalSoDVerified || !rep.EpochChainVerified || rep.EpochHeight != 4 || rep.EpochHead != "head-4" || rep.ShardCount != 8 {
		t.Fatalf("unexpected v3 report summary fields: %+v", rep)
	}
	if rep.TotalChecked != 6 {
		t.Fatalf("expected TotalChecked=6 (2 base + streaming + causal + transcript + epoch), got %d", rep.TotalChecked)
	}
	// Failed child report must propagate to parent AllVerified=false.
	if rep.AllVerified {
		t.Fatal("expected unverified child report to flip parent AllVerified=false")
	}

	// Verify failure paths set error messages and flip AllVerified=false.
	failRep := &model.SwarmProofReport{SwarmID: "sw-fail", AllVerified: true}
	AssembleV3ProofReport(failRep, V3ProofReportEnrichment{
		SwarmID:  "sw-fail",
		Snapshot: &model.SwarmSnapshot{ProtocolVersion: model.ProtocolVersionV3},
		StreamingReports: []StreamingReportProofInput{
			{TaskName: "t1", TaskID: "tid-1", Err: errors.New("corrupt streaming seal")},
		},
		CausalSoD: &CausalSoDProofInput{BuildErr: errors.New("sod cycle")},
		ProtocolTranscripts: []ProtocolV3TranscriptProofInput{
			{Nonce: "n2", ProtocolID: "proto-2", StageCount: 1, VerifyErr: errors.New("bad transcript sig")},
		},
		EpochChain: &EpochChainProofInput{
			ClusterID: "c1",
			Mode:      nex.QuorumMajority,
			Height:    1,
			VerifyErr: errors.New("broken epoch hash"),
		},
	})
	if failRep.AllVerified || failRep.CausalSoDVerified || failRep.EpochChainVerified {
		t.Fatalf("expected all failure flags false, got %+v", failRep)
	}
	if len(failRep.Items) != 4 {
		t.Fatalf("expected 4 failed items, got %d", len(failRep.Items))
	}
	for _, it := range failRep.Items {
		if it.Verified || strings.TrimSpace(it.Error) == "" {
			t.Fatalf("expected unverified item with error, got %+v", it)
		}
	}
}

func TestResolveV3ExportSelectionAndAssembleExport(t *testing.T) {
	t.Parallel()
	// Default (all false) selects all v3 proof families.
	def := ResolveV3ExportSelection(V3ExportFlags{})
	if !def.IncludeAll || !def.CausalSoD || !def.StreamingReports || !def.ThresholdAccords || !def.ProtocolV3 || !def.EpochChain {
		t.Fatalf("expected empty flags to select all v3 families, got %+v", def)
	}
	// Selective toggle limits to only the requested family.
	onlyEpoch := ResolveV3ExportSelection(V3ExportFlags{VerifyEpochChain: true})
	if onlyEpoch.IncludeAll || onlyEpoch.CausalSoD || onlyEpoch.StreamingReports || onlyEpoch.ThresholdAccords || onlyEpoch.ProtocolV3 || !onlyEpoch.EpochChain {
		t.Fatalf("expected selective EpochChain-only selection, got %+v", onlyEpoch)
	}

	// Detached export assembly: invalid unverified threshold bundle fails closed; open sealed accord does not fail.
	cache := NewVerifiedProofCache(64, 1<<20)
	res := AssembleV3ProofExport(cache, V3ExportAssemblyInput{
		BaseAllVerified: true,
		Snapshot:        &model.SwarmSnapshot{GoalStoreMode: GoalStoreModeSharded, ConsensusMode: model.ConsensusModeBFT},
		StoreStats:      &model.SwarmStoreStats{ShardCount: 4, ShardedTasks: 2},
		Selection:       def,
		CausalSoD:       &CausalSoDProofInput{Bundle: nex.CausalSoDProofBundle{}},
		StreamingReports: []StreamingExportInput{
			{Report: &nex.StreamingWorkReport{TaskID: "t1"}},
			{MissingWorkerPub: true},
		},
		ThresholdAccords: []ThresholdAccordExportInput{
			{GateID: "g-bad", AlreadyVerified: false, Bundle: nex.TwoPhaseThresholdAccordBundle{}},
		},
		SealedAccords: []SealedAccordExportInput{
			{GateID: "g-open", Phase: nex.AccordPhaseOpen, AlreadyVerified: false, Bundle: nex.TwoPhaseSealedAccordBundle{}},
		},
		ProtocolTranscripts: []ProtocolV3TranscriptExportInput{
			{Transcript: nex.ProtocolV3Transcript{}},
		},
		EpochChain: &EpochChainExportInput{
			Height:      2,
			HeadHash:    "h2",
			StateRoot:   "sr2",
			Commits:     []nex.EpochCommit{{Height: 1}, {Height: 2}},
			Checkpoints: []nex.CertifiedCheckpoint{{}},
		},
	})
	if res.AllVerified {
		t.Fatal("expected AllVerified=false due to missing worker pub and invalid unverified threshold bundle")
	}
	if !res.CausalSoDVerified || res.CausalSoDBundle == nil || !res.EpochChainVerified {
		t.Fatalf("expected CausalSoD and EpochChain verified, got %+v", res)
	}
	if len(res.StreamingWorkReports) != 1 || len(res.TwoPhaseThresholdAccords) != 1 || len(res.TwoPhaseSealedAccords) != 1 || len(res.EpochCommits) != 2 || len(res.CertifiedCheckpoints) != 1 {
		t.Fatalf("unexpected assembled export counts: %+v", res)
	}
	if res.GoalStoreMode != GoalStoreModeSharded || res.ShardCount != 4 || res.ShardedTasks != 2 {
		t.Fatalf("unexpected store metadata in export: %+v", res)
	}
}
