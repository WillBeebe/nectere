package swarm

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func v3TestNewIdentity(t *testing.T) (nex.Identity, nex.Public) {
	t.Helper()
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatalf("nex.NewIdentity: %v", err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatalf("id.Public: %v", err)
	}
	return id, pub
}

func v3TestApplyAccord(t *testing.T, acc *nex.Accord, id nex.Identity, pub nex.Public, scope, grant, action, reqID string, height uint64, fill func(*nex.AccordCommand)) string {
	t.Helper()
	cmd := acc.Prepare(pub.ID(), grant, scope, action, reqID, height)
	if fill != nil {
		fill(&cmd)
	}
	sig, err := nex.SignAccordCommand(id, cmd)
	if err != nil {
		t.Fatalf("SignAccordCommand(%s): %v", action, err)
	}
	head, err := acc.Apply(cmd, sig, height)
	if err != nil {
		t.Fatalf("Accord.Apply(%s): %v", action, err)
	}
	return head
}

func v3TestSignedGradedReview(
	t *testing.T,
	spec nex.ProtocolSpecV3,
	reviewer nex.Identity,
	stageID, targetDigest, family string,
	sev nex.ReviewSeverity,
	approve bool,
	score float64,
	assessment string,
) nex.GradedReview {
	t.Helper()
	rev, err := SignV3GradedReview(spec, reviewer, V3GradedReviewInput{
		StageID:      stageID,
		TargetDigest: targetDigest,
		ModelFamily:  family,
		Severity:     sev,
		Approve:      approve,
		Score:        score,
		Assessment:   assessment,
	})
	if err != nil {
		t.Fatalf("SignV3GradedReview(%s): %v", stageID, err)
	}
	return rev
}

func TestV3CausalSoD_ForkTaintLaunderingAndMultiHopSubLeaseClosure(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() { mgr.Close() })

	coordConv := "conv-v3-root-coord"
	noDecay := false
	s0, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "V3 CausalSoD Multi-Hop Tree",
		GoalPurpose:       "Verify Blueprint 7.5 fork-taint & transitive SubLease closure",
		CoordinatorConvID: coordConv,
		AutoSettle:        true,
		AutoDepthDecay:    &noDecay,
	})
	if err != nil {
		t.Fatalf("InitSwarm(S0): %v", err)
	}

	w0, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: coordConv, Name: "w0", Role: RoleWorker, Model: "hydrogen-high", Brief: "Root worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w0): %v", err)
	}
	// Two-hop fork chain + sibling fork sharing KV-prefix ForkRootConvID with w0,
	// even with different ModelFamily ("opus-high" -> "anthropic").
	w0Fork1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: coordConv, Name: "w0-fork1", Role: RoleWorker, ForkFrom: "w0", Model: "opus-high", Brief: "Hop-1 fork of w0",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w0-fork1): %v", err)
	}
	w0Fork2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: coordConv, Name: "w0-fork2", Role: RoleWorker, ForkFrom: "w0-fork1", Model: "opus-high", Brief: "Hop-2 fork of w0",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w0-fork2): %v", err)
	}
	w0Sib, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: coordConv, Name: "w0-sib", Role: RoleWorker, ForkFrom: "w0", Model: "hydrogen-high", Brief: "Sibling fork of w0",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w0-sib): %v", err)
	}
	vClean, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s0.SwarmID, CallerConvID: coordConv, Name: "v-clean", Role: RoleVerifier, Model: "opus-high", Brief: "Independent unforked verifier",
	})
	if err != nil {
		t.Fatalf("SpawnMember(v-clean): %v", err)
	}

	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: coordConv, Name: "t0_delegate", Purpose: "Root task delegated to S1",
		OwnedPaths: []string{"internal/swarm"}, Witnesses: []string{"v-clean"},
	}); err != nil {
		t.Fatalf("CreateTask(t0_delegate): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s0.SwarmID, CallerConvID: coordConv, TaskName: "t0_delegate", Assignee: "w0", Witnesses: []string{"v-clean"},
	}); err != nil {
		t.Fatalf("ClaimTask(t0_delegate): %v", err)
	}

	// Sprout S1 (depth=1) coordinated by w0.
	s1, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "S1 Child Swarm",
		GoalPurpose:       "Depth-1 child swarm",
		ParentSwarmID:     s0.SwarmID,
		ParentTaskName:    "t0_delegate",
		CoordinatorConvID: w0.ConversationID,
		PathEnvelope:      []string{"internal/swarm"},
		AutoSettle:        true,
		AutoDepthDecay:    &noDecay,
	})
	if err != nil {
		t.Fatalf("InitSwarm(S1): %v", err)
	}
	w1, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, Name: "w1", Role: RoleWorker, Model: "hydrogen-high", Brief: "Depth-1 worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w1): %v", err)
	}
	if _, err := mgr.CreateTask(CreateTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, Name: "t1_delegate", Purpose: "Child task delegated to S2",
		OwnedPaths: []string{"internal/swarm"},
	}); err != nil {
		t.Fatalf("CreateTask(t1_delegate): %v", err)
	}
	if _, err := mgr.ClaimTask(ClaimTaskRequest{
		SwarmID: s1.SwarmID, CallerConvID: w0.ConversationID, TaskName: "t1_delegate", Assignee: "w1",
	}); err != nil {
		t.Fatalf("ClaimTask(t1_delegate): %v", err)
	}

	// Sprout S2 (depth=2) coordinated by w1.
	s2, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "S2 Grandchild Swarm",
		GoalPurpose:       "Depth-2 grandchild swarm",
		ParentSwarmID:     s1.SwarmID,
		ParentTaskName:    "t1_delegate",
		CoordinatorConvID: w1.ConversationID,
		PathEnvelope:      []string{"internal/swarm"},
		AutoSettle:        true,
		AutoDepthDecay:    &noDecay,
	})
	if err != nil {
		t.Fatalf("InitSwarm(S2): %v", err)
	}
	w2, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s2.SwarmID, CallerConvID: w1.ConversationID, Name: "w2", Role: RoleWorker, Model: "hydrogen-high", Brief: "Depth-2 worker",
	})
	if err != nil {
		t.Fatalf("SpawnMember(w2): %v", err)
	}
	// Spawn a separate unforked decider in S2 (distinct from w0/w1/w2).
	s2Decider, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
		SwarmID: s2.SwarmID, CallerConvID: w1.ConversationID, Name: "s2-decider", Role: RoleOperator, Model: "hydrogen-high", Brief: "Independent S2 decider",
	})
	if err != nil {
		t.Fatalf("SpawnMember(s2-decider): %v", err)
	}

	// Verify lineage.go multi-hop PublicID hardening in isCrossTreeWitnessDisjointLocked:
	// w0 (grandparent delegator) has PublicID in S2's GrantChain/ParentLease.AncestorWorkers
	// and MUST be rejected as witness for w2 even if evaluated by PublicID alone!
	ls2, err := mgr.getLive(s2.SwarmID)
	if err != nil {
		t.Fatalf("getLive(S2): %v", err)
	}
	ls2.mu.RLock()
	w0Disjoint := ls2.isCrossTreeWitnessDisjointLocked("laundered-w0", w0.PublicID, "conv-alias-unused", ls2.state.Members["w2"])
	ls2.mu.RUnlock()
	if w0Disjoint {
		t.Fatalf("expected grandparent SubLease delegator w0 (%s) rejected by isCrossTreeWitnessDisjointLocked in S2", w0.PublicID)
	}

	// Build tree-aware V3CausalSoDManager for S2 via Manager.NewV3CausalSoDManager + lineage.go.
	sodMgr, err := mgr.NewV3CausalSoDManager(s2.SwarmID)
	if err != nil {
		t.Fatalf("mgr.NewV3CausalSoDManager(S2): %v", err)
	}

	// Verify full KV-prefix taint equivalence class around w0.
	if !sodMgr.AreForkTainted(w0.PublicID, w0Fork1.PublicID) ||
		!sodMgr.AreForkTainted(w0.PublicID, w0Fork2.PublicID) ||
		!sodMgr.AreForkTainted(w0Fork1.PublicID, w0Sib.PublicID) ||
		sodMgr.AreForkTainted(w0.PublicID, vClean.PublicID) {
		t.Fatalf("unexpected AreForkTainted results for w0 fork equivalence class")
	}
	closure, err := sodMgr.ForkTaintClosure(w0Fork2.PublicID)
	if err != nil {
		t.Fatalf("ForkTaintClosure: %v", err)
	}
	for _, wantID := range []string{w0.PublicID, w0Fork1.PublicID, w0Fork2.PublicID, w0Sib.PublicID} {
		if !slices.Contains(closure, wantID) {
			t.Fatalf("ForkTaintClosure missing %s: got %v", wantID, closure)
		}
	}

	// Register S2 execution stage for w2 and verify CausalWriters includes:
	// w2 (direct worker), w1 (depth-1 SubLease delegator), w0 (depth-0 SubLease delegator),
	// AND w0's entire fork closure (w0Fork1, w0Fork2, w0Sib)!
	if err := sodMgr.AddStage(nex.StageArtifactEvent{
		StageID:    "stage-s2-work",
		Generation: 1,
		WorkerID:   w2.PublicID,
	}); err != nil {
		t.Fatalf("AddStage(stage-s2-work): %v", err)
	}
	writers, err := sodMgr.CausalWriters("stage-s2-work")
	if err != nil {
		t.Fatalf("CausalWriters(stage-s2-work): %v", err)
	}
	for _, wantWriter := range []string{w2.PublicID, w1.PublicID, w0.PublicID, w0Fork1.PublicID, w0Fork2.PublicID, w0Sib.PublicID} {
		if !slices.Contains(writers, wantWriter) {
			t.Fatalf("CausalWriters(stage-s2-work) missing %s: got %v", wantWriter, writers)
		}
	}

	// Adversarial: EVERY ancestor SubLease delegator and EVERY forked cousin of w0
	// attempting reviewer or decider role on stage-s2-work MUST fail closed!
	for _, tc := range []struct {
		name    string
		actorID string
		wantErr error
	}{
		{"w2_self", w2.PublicID, nex.ErrCausalSoDViolation},
		{"w1_parent_delegator", w1.PublicID, nex.ErrCausalSoDViolation},
		{"w0_grandparent_delegator", w0.PublicID, nex.ErrCausalSoDViolation},
		{"w0_fork1_cousin", w0Fork1.PublicID, nex.ErrForkTaintViolation},
		{"w0_fork2_cousin", w0Fork2.PublicID, nex.ErrForkTaintViolation},
		{"w0_sibling_fork", w0Sib.PublicID, nex.ErrForkTaintViolation},
	} {
		if err := sodMgr.AdmitReviewer("stage-s2-work", tc.actorID); !errors.Is(err, tc.wantErr) || !errors.Is(err, nex.ErrCausalSoDViolation) {
			t.Fatalf("%s AdmitReviewer err = %v, want %v", tc.name, err, tc.wantErr)
		}
		if err := sodMgr.AdmitDecider("stage-s2-work", tc.actorID); !errors.Is(err, tc.wantErr) || !errors.Is(err, nex.ErrCausalSoDViolation) {
			t.Fatalf("%s AdmitDecider err = %v, want %v", tc.name, err, tc.wantErr)
		}
	}

	// Clean unforked witness vClean & independent s2Decider succeed, and offline
	// CausalSoDProofBundle verifies via nex.VerifyCausalSoDProof.
	if err := sodMgr.AdmitReviewer("stage-s2-work", vClean.PublicID); err != nil {
		t.Fatalf("AdmitReviewer(vClean): %v", err)
	}
	if err := sodMgr.AdmitDecider("stage-s2-work", s2Decider.PublicID); err != nil {
		t.Fatalf("AdmitDecider(s2Decider): %v", err)
	}
	if err := sodMgr.VerifyProofBundle(); err != nil {
		t.Fatalf("VerifyProofBundle: %v", err)
	}
	rawBundle, _, err := sodMgr.ExportAndVerifyProofBundleJSON()
	if err != nil {
		t.Fatalf("ExportAndVerifyProofBundleJSON: %v", err)
	}
	if _, err := VerifyCausalSoDProofBundleJSON(rawBundle); err != nil {
		t.Fatalf("VerifyCausalSoDProofBundleJSON: %v", err)
	}

	// Tampered exported bundle injecting w0Fork2 as reviewer MUST fail offline VerifyCausalSoDProof!
	tamperedBundle, err := sodMgr.ExportProofBundle()
	if err != nil {
		t.Fatalf("ExportProofBundle: %v", err)
	}
	tamperedBundle.Stages[0].Reviewers = append(tamperedBundle.Stages[0].Reviewers, w0Fork2.PublicID)
	if err := nex.VerifyCausalSoDProof(tamperedBundle); !errors.Is(err, nex.ErrForkTaintViolation) {
		t.Fatalf("tampered fork-tainted reviewer offline proof err = %v, want ErrForkTaintViolation", err)
	}
}

func TestV3CausalSoD_AntiDissentToSeizeApproveFalseMajorBypassRejected(t *testing.T) {
	wID, wPub := v3TestNewIdentity(t)
	disID, disPub := v3TestNewIdentity(t)
	disCousinID, disCousinPub := v3TestNewIdentity(t)
	_ = disCousinID
	freshID, freshPub := v3TestNewIdentity(t)
	sameFamFreshID, sameFamFreshPub := v3TestNewIdentity(t)
	_ = sameFamFreshID
	coordID, coordPub := v3TestNewIdentity(t)

	pol := nex.CausalSoDPolicy{
		RequireCrossFamilyRemediation: true,
		TrustedAuthorizers: map[string]ed25519.PublicKey{
			coordPub.ID(): append(ed25519.PublicKey(nil), coordPub.Signing...),
		},
	}

	registerActors := func(m *V3CausalSoDManager) {
		t.Helper()
		for _, a := range []struct {
			name string
			pub  nex.Public
			fam  string
			conv string
			src  string
			root string
			crd  bool
		}{
			{"w1", wPub, "google", "conv-w1", "", "conv-w1", false},
			{"wit-dis", disPub, "anthropic", "conv-dis", "", "conv-dis", false},
			{"wit-dis-cousin", disCousinPub, "openai", "conv-dis-cousin", "conv-dis", "conv-dis", false},
			{"wit-fresh", freshPub, "meta", "conv-fresh", "", "conv-fresh", false},
			{"wit-samefam", sameFamFreshPub, "anthropic", "conv-samefam", "", "conv-samefam", false},
			{"coordinator", coordPub, "google", "conv-coord", "", "conv-coord", true},
		} {
			if _, err := m.RegisterActorWithPublic(a.name, a.pub, a.fam, a.conv, a.src, a.root, a.crd); err != nil {
				t.Fatalf("RegisterActorWithPublic(%s): %v", a.name, err)
			}
		}
	}

	// 1. Direct RecordReviewOutcome test: {Approve: false, Severity: SeverityMajor}
	//    under MaxAllowedMajor=1 (where SeverityMajor.IsBlocking(policy)==false!)
	//    MUST still record blocking dissent fail-closed because !approve!
	directMgr := NewV3CausalSoDManager(pol)
	registerActors(directMgr)
	if err := directMgr.AddStage(nex.StageArtifactEvent{StageID: "e1", Generation: 1, WorkerID: wPub.ID()}); err != nil {
		t.Fatal(err)
	}
	if err := directMgr.AddStage(nex.StageArtifactEvent{StageID: "e2", Generation: 2, ParentStageIDs: []string{"e1"}}); err != nil {
		t.Fatal(err)
	}
	if err := directMgr.AddStage(nex.StageArtifactEvent{StageID: "e-dummy", Generation: 1, WorkerID: freshPub.ID()}); err != nil {
		t.Fatal(err)
	}
	if err := directMgr.AddStage(nex.StageArtifactEvent{StageID: "e2-dummy", Generation: 2, ParentStageIDs: []string{"e-dummy"}}); err != nil {
		t.Fatal(err)
	}

	reviewPolicy := nex.GradedReviewPolicy{MaxAllowedMajor: 1, BlockOnCritical: true, MinAverageScore: 0.80}
	if nex.SeverityMajor.IsBlocking(reviewPolicy) {
		t.Fatalf("precondition: SeverityMajor should not be blocking by severity alone")
	}
	if err := directMgr.RecordReviewOutcome("e1", "wit-dis", false, nex.SeverityMajor, reviewPolicy); err != nil {
		t.Fatalf("RecordReviewOutcome(Approve:false, SeverityMajor): %v", err)
	}
	// SeverityBlocking with Approve:true MUST fail closed.
	if err := directMgr.RecordReviewOutcome("e1", "wit-fresh", true, nex.SeverityBlocking, reviewPolicy); !errors.Is(err, nex.ErrProtocolV3Review) {
		t.Fatalf("SeverityBlocking+Approve=true err = %v, want ErrProtocolV3Review", err)
	}

	// Unilateral remediation seizure attempts on e2, e2-dummy (dummy-parent bypass),
	// and via forked cousin MUST fail closed with ErrDissentSeizeViolation!
	if err := directMgr.AdmitWorker("e2", "wit-dis"); !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("unilateral seize on e2 err = %v, want ErrDissentSeizeViolation", err)
	}
	if err := directMgr.AdmitWorker("e2-dummy", "wit-dis"); !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("dummy-parent unilateral seize err = %v, want ErrDissentSeizeViolation", err)
	}
	if err := directMgr.AdmitWorker("e2", "wit-dis-cousin"); !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("forked-cousin unilateral seize err = %v, want ErrDissentSeizeViolation", err)
	}

	// 2. Full ProtocolSpecV3 + V3CausalSoDManager + VerifyTranscriptAndProof check:
	//    {Approve: false, Severity: SeverityMajor} triggers QuorumRejected -> TransitionOnRejected,
	//    blocks unilateral AdmitStageReport AND offline VerifyTranscriptAndProof, and permits
	//    authorized coordinator remediation reviewed by fresh cross-family witness.
	makeSpec := func(m *V3CausalSoDManager) nex.ProtocolSpecV3 {
		return nex.ProtocolSpecV3{
			Version:      nex.ProtocolVersionV3,
			ProtocolID:   "proto-v3-anti-dissent-major",
			Nonce:        "run-1",
			Participants: m.Participants(),
			Stages: []nex.StageSpec{
				{
					ID:               "stage_review",
					Kind:             nex.StageKindReview,
					Entry:            true,
					AllowedWorkers:   []string{wPub.ID()},
					AllowedWitnesses: []string{disPub.ID()},
					AllowedDeciders:  []string{coordPub.ID()},
					Quorum:           &nex.WitnessQuorum{RequiredM: 1, TotalN: 1},
				},
				{
					ID:               "stage_remed",
					Kind:             nex.StageKindWork,
					Terminal:         true,
					AllowedWorkers:   []string{disPub.ID()},
					AllowedWitnesses: []string{freshPub.ID()},
					AllowedDeciders:  []string{coordPub.ID()},
					Quorum:           &nex.WitnessQuorum{RequiredM: 1, TotalN: 1},
				},
			},
			Transitions: []nex.TransitionRule{
				{From: "stage_review", To: "stage_remed", Condition: nex.TransitionOnRejected},
			},
			ReviewPolicy: reviewPolicy,
			SoDValidator: m.Validator(),
		}
	}

	liveMgr := NewV3CausalSoDManager(pol)
	registerActors(liveMgr)
	if err := liveMgr.AddStage(nex.StageArtifactEvent{StageID: "stage_review", Generation: 1}); err != nil {
		t.Fatal(err)
	}
	if err := liveMgr.AddStage(nex.StageArtifactEvent{StageID: "stage_remed", Generation: 2, ParentStageIDs: []string{"stage_review"}}); err != nil {
		t.Fatal(err)
	}
	spec := makeSpec(liveMgr)
	specDigest, err := spec.Digest()
	if err != nil {
		t.Fatal(err)
	}

	rep1, err := nex.SignStageReport(wID, nex.StageReport{
		ProtocolID: spec.ProtocolID, SpecDigest: specDigest, StageID: "stage_review",
		ModelFamily: "google", Digest: nex.Hash("work-1"), SubmittedAt: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := liveMgr.AdmitStageReport(spec, rep1); err != nil {
		t.Fatalf("AdmitStageReport(stage_review): %v", err)
	}

	majorReject := v3TestSignedGradedReview(t, spec, disID, "stage_review", rep1.Digest, "anthropic", nex.SeverityMajor, false, 0.2, "major defect, reject")
	if err := liveMgr.AdmitGradedReview(spec, majorReject); err != nil {
		t.Fatalf("AdmitGradedReview(majorReject): %v", err)
	}

	trRej, err := nex.SignStageTransition(coordID, nex.StageTransitionRecord{
		ProtocolID: spec.ProtocolID, SpecDigest: specDigest,
		FromStage: "stage_review", ToStage: "stage_remed", Condition: nex.TransitionOnRejected, Timestamp: 15,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := liveMgr.AdmitStageTransition(spec, trRej); err != nil {
		t.Fatalf("AdmitStageTransition: %v", err)
	}

	repSeize, err := nex.SignStageReport(disID, nex.StageReport{
		ProtocolID: spec.ProtocolID, SpecDigest: specDigest, StageID: "stage_remed",
		ModelFamily: "anthropic", Digest: nex.Hash("seize-patch"), SubmittedAt: 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := liveMgr.AdmitStageReport(spec, repSeize); !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("live AdmitStageReport unilateral seizure after Approve:false/Major err = %v, want ErrDissentSeizeViolation", err)
	}

	freshApprove := v3TestSignedGradedReview(t, spec, freshID, "stage_remed", repSeize.Digest, "meta", nex.SeverityAdvisory, true, 0.96, "verified fix")
	transcript := nex.ProtocolV3Transcript{
		ProtocolID: spec.ProtocolID,
		Stages: []nex.StageExecution{
			{StageID: "stage_review", Report: &rep1, Reviews: []nex.GradedReview{majorReject}, Status: nex.QuorumRejected},
			{StageID: "stage_remed", Report: &repSeize, Reviews: []nex.GradedReview{freshApprove}, Status: nex.QuorumAccepted},
		},
		Transitions: []nex.StageTransitionRecord{trRej},
	}

	// Offline replay against BOTH liveMgr and a brand-new freshMgr rejects unilateral seizure!
	if err := liveMgr.VerifyTranscriptAndProof(spec, transcript); !errors.Is(err, nex.ErrProtocolV3SoD) || !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("live VerifyTranscriptAndProof unilateral seizure err = %v, want ErrProtocolV3SoD+ErrDissentSeizeViolation", err)
	}
	freshMgr := NewV3CausalSoDManager(pol)
	registerActors(freshMgr)
	freshSpec := makeSpec(freshMgr)
	if err := freshMgr.VerifyTranscriptAndProof(freshSpec, transcript); !errors.Is(err, nex.ErrProtocolV3SoD) || !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("fresh offline VerifyTranscriptAndProof unilateral seizure err = %v, want ErrProtocolV3SoD+ErrDissentSeizeViolation", err)
	}

	// Now authorize remediation transition via coordinator -> fresh witness review passes!
	remedStage := nex.StageArtifactEvent{StageID: "stage_remed", Generation: 2, ParentStageIDs: []string{"stage_review"}}
	if _, err := liveMgr.AuthorizeCoordinatorRemediation("stage_review", &remedStage, coordID.Signing, "coordinator", "wit-dis"); err != nil {
		t.Fatalf("AuthorizeCoordinatorRemediation: %v", err)
	}
	// Same-family fresh reviewer on remediation stage MUST fail cross-family check.
	if err := liveMgr.AdmitReviewer("stage_remed", "wit-samefam"); !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("same-family remediation reviewer err = %v, want ErrDissentSeizeViolation", err)
	}
	// Remediator self-review MUST fail.
	if err := liveMgr.AdmitReviewer("stage_remed", "wit-dis"); !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("remediator self-review err = %v, want ErrDissentSeizeViolation", err)
	}

	if err := liveMgr.AdmitStageReport(spec, repSeize); err != nil {
		t.Fatalf("authorized AdmitStageReport(stage_remed): %v", err)
	}
	if err := liveMgr.AdmitGradedReview(spec, freshApprove); err != nil {
		t.Fatalf("authorized AdmitGradedReview(freshApprove): %v", err)
	}
	if err := liveMgr.VerifyTranscriptAndProof(spec, transcript); err != nil {
		t.Fatalf("authorized VerifyTranscriptAndProof: %v", err)
	}
	if err := liveMgr.VerifyProofBundle(); err != nil {
		t.Fatalf("authorized VerifyProofBundle: %v", err)
	}
}

func TestV3CausalSoD_KeyRotationPuppetAccordVoterRejected(t *testing.T) {
	wID, wPub := v3TestNewIdentity(t)
	_ = wID
	disID, disPub := v3TestNewIdentity(t)
	_ = disID
	freshID, freshPub := v3TestNewIdentity(t)
	_ = freshID
	decID, decPub := v3TestNewIdentity(t)
	_ = decID
	coordID, coordPub := v3TestNewIdentity(t)

	// Ephemeral / rotated Accord voter keypairs (disguised puppets NOT pinned to original graph keys).
	rot1ID, rot1Pub := v3TestNewIdentity(t)
	rot2ID, rot2Pub := v3TestNewIdentity(t)
	rot3ID, rot3Pub := v3TestNewIdentity(t)

	// Build a valid resolved Accord using the rotated keypairs.
	remTask := nex.TaskSpec{
		GoalID:            nex.Hash("remediation-goal"),
		Nonce:             "rem-puppet-check",
		Purpose:           "Authorize remediation via Accord",
		Scope:             "remed/v3",
		SpecificationHash: nex.Hash("spec"),
		AcceptanceHash:    nex.Hash("acc"),
		FailurePolicyHash: nex.Hash("fail"),
		Authority:         rot1Pub,
		Outputs:           []string{"patch"},
		FailureOutputs:    []string{"diag"},
	}
	accSpec := nex.AccordSpec{
		Version:      nex.AccordVersion,
		Nonce:        "accord-puppet-1",
		Purpose:      "Remediation Accord vote",
		Scope:        "remed/v3",
		PolicyHash:   nex.Hash("policy"),
		Participants: []nex.Public{rot1Pub, rot2Pub, rot3Pub},
		Roles: []nex.AccordRoleGrant{
			{ID: "g1", Actor: rot1Pub.ID(), Scope: "remed/v3", DomainRoles: []string{"r1"}, Permissions: []nex.AccordPermission{nex.AccordPermitVote, nex.AccordPermitResolve}, Weight: 1, ExpiresAtHeight: 20, LimitsHash: nex.Hash("l1")},
			{ID: "g2", Actor: rot2Pub.ID(), Scope: "remed/v3", DomainRoles: []string{"r2"}, Permissions: []nex.AccordPermission{nex.AccordPermitVote}, Weight: 1, ExpiresAtHeight: 20, LimitsHash: nex.Hash("l2")},
			{ID: "g3", Actor: rot3Pub.ID(), Scope: "remed/v3", DomainRoles: []string{"r3"}, Permissions: []nex.AccordPermission{nex.AccordPermitVote}, Weight: 1, ExpiresAtHeight: 20, LimitsHash: nex.Hash("l3")},
		},
		Options: []nex.AccordOption{
			{ID: "opt-rem", Title: "Authorize remediation", Priority: 1, Binding: nex.OptionBinding{Kind: nex.BindingTaskSpec, TaskSpec: &remTask}},
			{ID: "opt-deny", Title: "Deny", Priority: 2, Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "refuse", ActionHash: nex.Hash("deny")}},
		},
		VoteByHeight:    10,
		ResolveByHeight: 20,
		Rules: nex.DecisionRules{
			BallotMode:             nex.BallotApproval,
			MinParticipationCount:  3,
			MinParticipationWeight: 3,
			MinApprovalCount:       2,
			MinApprovalWeight:      2,
			Veto:                   nex.VetoPolicy{Mode: nex.VetoDisabled},
			TieBreak:               nex.TieBreakLowestPriority,
		},
		MaxEvents: 32,
	}
	acc, err := nex.NewAccord(accSpec)
	if err != nil {
		t.Fatalf("nex.NewAccord: %v", err)
	}
	v3TestApplyAccord(t, acc, rot1ID, rot1Pub, accSpec.Scope, "g1", "vote", "v1", 2, func(c *nex.AccordCommand) {
		c.Vote = &nex.VotePayload{OptionID: "opt-rem", Position: nex.BallotApprove, RationaleHash: nex.Hash("ok1")}
	})
	v3TestApplyAccord(t, acc, rot2ID, rot2Pub, accSpec.Scope, "g2", "vote", "v2", 3, func(c *nex.AccordCommand) {
		c.Vote = &nex.VotePayload{OptionID: "opt-rem", Position: nex.BallotApprove, RationaleHash: nex.Hash("ok2")}
	})
	v3TestApplyAccord(t, acc, rot3ID, rot3Pub, accSpec.Scope, "g3", "vote", "v3", 4, func(c *nex.AccordCommand) {
		c.Vote = &nex.VotePayload{OptionID: "opt-rem", Position: nex.BallotApprove, RationaleHash: nex.Hash("ok3")}
	})
	head := v3TestApplyAccord(t, acc, rot1ID, rot1Pub, accSpec.Scope, "g1", "resolve", "res-1", 10, func(c *nex.AccordCommand) {
		c.Resolve = &nex.ResolvePayload{ReasonHash: nex.Hash("decided")}
	})

	accAuth, err := nex.NewAccordRemediationAuthorization("e2", "e1", disPub.ID(), coordPub.ID(), coordID.Signing, nex.AccordRemediationProof{
		Bundle:           acc.Bundle(),
		ExpectedAccordID: acc.View().ID,
		ExpectedHead:     head,
		Task:             remTask,
	})
	if err != nil {
		t.Fatalf("NewAccordRemediationAuthorization: %v", err)
	}

	baseActors := func(m *V3CausalSoDManager) {
		t.Helper()
		for _, a := range []struct {
			name string
			pub  nex.Public
			fam  string
			conv string
			crd  bool
		}{
			{"w1", wPub, "google", "conv-w1", false},
			{"wit-dis", disPub, "anthropic", "conv-dis", false},
			{"wit-fresh", freshPub, "openai", "conv-fresh", false},
			{"decider", decPub, "meta", "conv-dec", false},
			{"coordinator", coordPub, "google", "conv-coord", true},
		} {
			if _, err := m.RegisterActorWithPublic(a.name, a.pub, a.fam, a.conv, "", a.conv, a.crd); err != nil {
				t.Fatal(err)
			}
		}
		if err := m.AddStage(nex.StageArtifactEvent{
			StageID:            "e1",
			Generation:         1,
			WorkerID:           wPub.ID(),
			Reviewers:          []string{disPub.ID()},
			Deciders:           []string{decPub.ID()},
			BlockingDissenters: []string{disPub.ID()},
		}); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Key-rotation puppet voters (unpinned keys NOT in CausalSoDGraph or TrustedAccordVoters)
	//    MUST fail closed with ErrDissentSeizeViolation!
	puppetMgr := NewV3CausalSoDManager(nex.CausalSoDPolicy{
		RequireCrossFamilyRemediation: true,
		TrustedAuthorizers: map[string]ed25519.PublicKey{
			coordPub.ID(): append(ed25519.PublicKey(nil), coordPub.Signing...),
		},
	})
	baseActors(puppetMgr)
	remedPuppet := nex.StageArtifactEvent{
		StageID:        "e2",
		Generation:     2,
		ParentStageIDs: []string{"e1"},
		Reviewers:      []string{freshPub.ID()},
		Deciders:       []string{decPub.ID()},
	}
	if err := puppetMgr.AuthorizeRemediation("e1", &remedPuppet, *accAuth); !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("unpinned key-rotation puppet Accord voters err = %v, want ErrDissentSeizeViolation", err)
	}

	// 2. Partial pinning (2 pinned + 1 unpinned rotated puppet voter) MUST ALSO fail closed!
	partialMgr := NewV3CausalSoDManager(nex.CausalSoDPolicy{
		RequireCrossFamilyRemediation: true,
		TrustedAuthorizers: map[string]ed25519.PublicKey{
			coordPub.ID(): append(ed25519.PublicKey(nil), coordPub.Signing...),
		},
	})
	baseActors(partialMgr)
	if err := partialMgr.AddTrustedAccordVoter(rot1Pub.ID(), rot1Pub.Signing); err != nil {
		t.Fatal(err)
	}
	if err := partialMgr.AddTrustedAccordVoter(rot2Pub.ID(), rot2Pub.Signing); err != nil {
		t.Fatal(err)
	}
	if err := partialMgr.AuthorizeRemediation("e1", &remedPuppet, *accAuth); !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("partial unpinned rotated puppet Accord voter err = %v, want ErrDissentSeizeViolation", err)
	}

	// 3. Puppet Accord where a tainted dissenter's key voted (even if pinned) MUST fail closed!
	taintedVoterMgr := NewV3CausalSoDManager(nex.CausalSoDPolicy{
		RequireCrossFamilyRemediation: true,
		TrustedAuthorizers: map[string]ed25519.PublicKey{
			coordPub.ID(): append(ed25519.PublicKey(nil), coordPub.Signing...),
		},
	})
	baseActors(taintedVoterMgr)
	// Suppose rot3's actor ID was actually the dissenting witness who rotated keys:
	_, altRotPriv, _ := ed25519.GenerateKey(rand.Reader)
	_ = altRotPriv
	if err := taintedVoterMgr.AddTrustedAccordVoter(rot1Pub.ID(), rot1Pub.Signing); err != nil {
		t.Fatal(err)
	}
	if err := taintedVoterMgr.AddTrustedAccordVoter(rot2Pub.ID(), rot2Pub.Signing); err != nil {
		t.Fatal(err)
	}
	// Pin rot3 under disPub's signing key -> key mismatch against rot3Pub MUST fail!
	if err := taintedVoterMgr.AddTrustedAccordVoter(rot3Pub.ID(), disPub.Signing); err != nil {
		t.Fatal(err)
	}
	if err := taintedVoterMgr.AuthorizeRemediation("e1", &remedPuppet, *accAuth); !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("key-mismatch / tainted Accord voter err = %v, want ErrDissentSeizeViolation", err)
	}

	// 4. Genuine independent Accord voters pinned via AddTrustedAccordVoter PASSES and
	//    verifies cleanly offline via VerifyProofBundle / nex.VerifyCausalSoDProof!
	validMgr := NewV3CausalSoDManager(nex.CausalSoDPolicy{
		RequireCrossFamilyRemediation: true,
		TrustedAuthorizers: map[string]ed25519.PublicKey{
			coordPub.ID(): append(ed25519.PublicKey(nil), coordPub.Signing...),
		},
	})
	baseActors(validMgr)
	for _, vp := range []nex.Public{rot1Pub, rot2Pub, rot3Pub} {
		if err := validMgr.AddTrustedAccordVoter(vp.ID(), vp.Signing); err != nil {
			t.Fatal(err)
		}
	}
	remedValid := nex.StageArtifactEvent{
		StageID:        "e2",
		Generation:     2,
		ParentStageIDs: []string{"e1"},
		Reviewers:      []string{freshPub.ID()},
		Deciders:       []string{decPub.ID()},
	}
	if err := validMgr.AuthorizeRemediation("e1", &remedValid, *accAuth); err != nil {
		t.Fatalf("pinned independent Accord remediation expected PASS, got %v", err)
	}
	if err := validMgr.VerifyProofBundle(); err != nil {
		t.Fatalf("VerifyProofBundle after valid Accord remediation: %v", err)
	}
}

func TestV3CausalSoD_ConcurrentRaceAndImmutableIdentity(t *testing.T) {
	_, wPub := v3TestNewIdentity(t)
	_, wForkPub := v3TestNewIdentity(t)
	_, rPub := v3TestNewIdentity(t)
	_, dPub := v3TestNewIdentity(t)
	_, rotPub := v3TestNewIdentity(t)

	mgr := NewV3CausalSoDManager()
	if _, err := mgr.RegisterActorWithPublic("w1", wPub, "google", "conv-w1", "", "conv-w1", false); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.RegisterActorWithPublic("w1-fork", wForkPub, "anthropic", "conv-w1-f", "conv-w1", "conv-w1", false); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.RegisterActorWithPublic("r1", rPub, "anthropic", "conv-r1", "", "conv-r1", false); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.RegisterActorWithPublic("d1", dPub, "openai", "conv-d1", "", "conv-d1", false); err != nil {
		t.Fatal(err)
	}
	if err := mgr.AddStage(nex.StageArtifactEvent{StageID: "s1", Generation: 1, WorkerID: wPub.ID()}); err != nil {
		t.Fatal(err)
	}
	if err := mgr.AdmitReviewer("s1", "r1"); err != nil {
		t.Fatal(err)
	}
	if err := mgr.AdmitDecider("s1", "d1"); err != nil {
		t.Fatal(err)
	}

	// Immutable identity check: attempting to re-register w1's ID with a different PubKey fails closed.
	if err := mgr.EnsureActor(nex.ActorIdentity{
		ID:     wPub.ID(),
		PubKey: append(ed25519.PublicKey(nil), rotPub.Signing...),
		ConvID: "conv-w1",
	}); !errors.Is(err, nex.ErrCausalSoDViolation) {
		t.Fatalf("mutating actor PubKey err = %v, want ErrCausalSoDViolation", err)
	}

	// Concurrent -race safety across reads, proof exports, offline checks, and rejected mutations.
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			writers, err := mgr.CausalWriters("s1")
			if err != nil || !slices.Contains(writers, wForkPub.ID()) {
				errs <- fmt.Errorf("g=%d CausalWriters err=%v writers=%v", idx, err, writers)
				return
			}
			if !mgr.AreForkTainted("w1", "w1-fork") {
				errs <- fmt.Errorf("g=%d expected fork taint", idx)
				return
			}
			if _, err := mgr.ForkTaintClosure("w1"); err != nil {
				errs <- fmt.Errorf("g=%d ForkTaintClosure: %v", idx, err)
				return
			}
			if err := mgr.VerifyProofBundle(); err != nil {
				errs <- fmt.Errorf("g=%d VerifyProofBundle: %v", idx, err)
				return
			}
			if err := mgr.AdmitReviewer("s1", "w1-fork"); !errors.Is(err, nex.ErrForkTaintViolation) {
				errs <- fmt.Errorf("g=%d AdmitReviewer(w1-fork) err=%v", idx, err)
				return
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
