package swarm

import (
	"bytes"
	"crypto/ed25519"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/commitment/v3"
	"github.com/WillBeebe/nexum/v3/nex"
)

func v3TestNewIdentities(t *testing.T, n int) ([]nex.Identity, []nex.Public) {
	t.Helper()
	ids, pubs := make([]nex.Identity, n), make([]nex.Public, n)
	for i := range n {
		ids[i], pubs[i] = v3TestIdentity(t)
	}
	return ids, pubs
}

func v3TestSpec(id, nonce, purpose string, participants []nex.Public, stages []nex.StageSpec, transitions []nex.TransitionRule, policy nex.GradedReviewPolicy, val nex.SoDValidator) nex.ProtocolSpecV3 {
	return nex.ProtocolSpecV3{
		Version: nex.ProtocolVersionV3, ProtocolID: id, Nonce: nonce, Purpose: purpose,
		Participants: participants, Stages: stages, Transitions: transitions, ReviewPolicy: policy, SoDValidator: val,
	}
}

func v3TestSignedGradedReview(t *testing.T, spec nex.ProtocolSpecV3, reviewer nex.Identity, stageID, targetDigest, family string, sev nex.ReviewSeverity, approve bool, score float64, assessment string) nex.GradedReview {
	t.Helper()
	rev, err := SignV3GradedReview(spec, reviewer, V3GradedReviewInput{
		StageID: stageID, TargetDigest: targetDigest, ModelFamily: family,
		Severity: sev, Approve: approve, Score: score, Assessment: assessment,
	})
	noErr(t, err, "SignV3GradedReview", stageID)
	return rev
}

type v3TestActor struct {
	name, fam, conv, src, root string
	pub                        nex.Public
	crd                        bool
}

func v3TestRegisterActors(t *testing.T, m *V3CausalSoDManager, actors ...v3TestActor) {
	t.Helper()
	for _, a := range actors {
		root := a.root
		if root == "" && a.src == "" {
			root = a.conv
		}
		noErr(t, drop(m.RegisterActorWithPublic(a.name, a.pub, a.fam, a.conv, a.src, root, a.crd)), "RegisterActorWithPublic", a.name)
	}
}

func TestV3CausalSoD_ForkTaintLaunderingAndMultiHopSubLeaseClosure(t *testing.T) {
	f0 := newTestHarness(t, withNoLS()).initSwarm("conv-coord-sod0", "V3 CausalSoD Multi-Hop Tree", "Verify Blueprint 7.5 fork-taint & transitive SubLease closure", func(r *InitSwarmRequest) {
		r.AutoSettle, r.AutoDepthDecay = true, boolPtr(false)
	})
	w0 := f0.spawn("w0", RoleWorker, "pro")
	w0Fork1 := f0.spawn("w0-fork1", RoleWorker, "opus-high", func(r *SpawnMemberRequest) { r.ForkFrom = "w0" })
	w0Fork2 := f0.spawn("w0-fork2", RoleWorker, "opus-high", func(r *SpawnMemberRequest) { r.ForkFrom = "w0-fork1" })
	w0Sib := f0.spawn("w0-sib", RoleWorker, "pro", func(r *SpawnMemberRequest) { r.ForkFrom = "w0" })
	vClean := f0.spawn("v-clean", RoleVerifier, "opus-high")

	f0.task("t0_delegate", "Root task", func(r *CreateTaskRequest) {
		r.OwnedPaths, r.Witnesses = []string{"internal/swarm"}, []string{"v-clean"}
	})
	f0.claim("t0_delegate", "w0", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v-clean"} })

	f1 := f0.sprout("w0", "t0_delegate", "S1 Child", func(r *InitSwarmRequest) {
		r.PathEnvelope, r.AutoSettle, r.AutoDepthDecay = []string{"internal/swarm"}, true, boolPtr(false)
	})
	f1.spawn("w1", RoleWorker, "pro")
	f1.task("t1_delegate", "Child task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"internal/swarm"} })
	f1.claim("t1_delegate", "w1")

	f2 := f1.sprout("w1", "t1_delegate", "S2 Grandchild", func(r *InitSwarmRequest) {
		r.PathEnvelope, r.AutoSettle, r.AutoDepthDecay = []string{"internal/swarm"}, true, boolPtr(false)
	})
	w2 := f2.spawn("w2", RoleWorker, "pro")
	s2Decider := f2.spawn("s2-decider", RoleOperator, "pro")

	ls2 := f2.live()
	ls2.mu.RLock()
	w0Disjoint := ls2.isCrossTreeWitnessDisjointLocked("laundered-w0", w0.PublicID, "conv-alias-unused", ls2.aggregate.Member("w2"))
	ls2.mu.RUnlock()
	wantTrue(t, !w0Disjoint, "expected grandparent SubLease delegator w0 (%s) rejected in S2", w0.PublicID)

	sodMgr, err := f0.mgr.NewV3CausalSoDManager(f2.id)
	noErr(t, err, "NewV3CausalSoDManager(S2)")
	wantTrue(t, sodMgr.AreForkTainted(w0.PublicID, w0Fork1.PublicID) && sodMgr.AreForkTainted(w0.PublicID, w0Fork2.PublicID) &&
		sodMgr.AreForkTainted(w0Fork1.PublicID, w0Sib.PublicID) && !sodMgr.AreForkTainted(w0.PublicID, vClean.PublicID), "unexpected AreForkTainted results")

	closure, err := sodMgr.ForkTaintClosure(w0Fork2.PublicID)
	noErr(t, err, "ForkTaintClosure")
	for _, wantID := range []string{w0.PublicID, w0Fork1.PublicID, w0Fork2.PublicID, w0Sib.PublicID} {
		wantTrue(t, slices.Contains(closure, wantID), "ForkTaintClosure missing %s: %v", wantID, closure)
	}

	noErr(t, sodMgr.AddStage(nex.StageArtifactEvent{StageID: "stage-s2-work", Generation: 1, WorkerID: w2.PublicID}), "AddStage")
	writers, err := sodMgr.CausalWriters("stage-s2-work")
	noErr(t, err, "CausalWriters")
	for _, want := range []string{w2.PublicID, f1.state().Members["w1"].PublicID, w0.PublicID, w0Fork1.PublicID, w0Fork2.PublicID, w0Sib.PublicID} {
		wantTrue(t, slices.Contains(writers, want), "CausalWriters missing %s: %v", want, writers)
	}

	for _, tc := range []struct {
		name, actorID string
		want          error
	}{
		{"w2_self", w2.PublicID, nex.ErrCausalSoDViolation},
		{"w1_parent_delegator", f1.state().Members["w1"].PublicID, nex.ErrCausalSoDViolation},
		{"w0_grandparent_delegator", w0.PublicID, nex.ErrCausalSoDViolation},
		{"w0_fork1_cousin", w0Fork1.PublicID, nex.ErrForkTaintViolation},
		{"w0_fork2_cousin", w0Fork2.PublicID, nex.ErrForkTaintViolation},
		{"w0_sibling_fork", w0Sib.PublicID, nex.ErrForkTaintViolation},
	} {
		for _, op := range []struct {
			fn   func(string, string) error
			role string
		}{{sodMgr.AdmitReviewer, "AdmitReviewer"}, {sodMgr.AdmitDecider, "AdmitDecider"}} {
			err := op.fn("stage-s2-work", tc.actorID)
			wantTrue(t, errors.Is(err, tc.want) && errors.Is(err, nex.ErrCausalSoDViolation), "%s %s err = %v, want %v", tc.name, op.role, err, tc.want)
		}
	}

	noErr(t, sodMgr.AdmitReviewer("stage-s2-work", vClean.PublicID), "AdmitReviewer(vClean)")
	noErr(t, sodMgr.AdmitDecider("stage-s2-work", s2Decider.PublicID), "AdmitDecider(s2Decider)")
	noErr(t, sodMgr.VerifyProofBundle(), "VerifyProofBundle")
	rawBundle, _, err := sodMgr.ExportAndVerifyProofBundleJSON()
	noErr(t, err, "ExportAndVerifyProofBundleJSON")
	noErr(t, drop(VerifyCausalSoDProofBundleJSON(rawBundle)), "VerifyCausalSoDProofBundleJSON")

	tampered, err := sodMgr.ExportProofBundle()
	noErr(t, err, "ExportProofBundle")
	tampered.Stages[0].Reviewers = append(tampered.Stages[0].Reviewers, w0Fork2.PublicID)
	wantTrue(t, errors.Is(nex.VerifyCausalSoDProof(tampered), nex.ErrForkTaintViolation), "tampered proof should fail with ErrForkTaintViolation")
}

func TestV3CausalSoD_AntiDissentToSeizeApproveFalseMajorBypassRejected(t *testing.T) {
	ids, pubs := v3TestNewIdentities(t, 6)
	wID, disID, freshID, coordID := ids[0], ids[1], ids[3], ids[5]
	wPub, disPub, disCousinPub, freshPub, sameFamPub, coordPub := pubs[0], pubs[1], pubs[2], pubs[3], pubs[4], pubs[5]

	pol := nex.CausalSoDPolicy{
		RequireCrossFamilyRemediation: true,
		TrustedAuthorizers:            map[string]ed25519.PublicKey{coordPub.ID(): slices.Clone(coordPub.Signing)},
	}
	actors := []v3TestActor{
		{name: "w1", fam: "google", conv: "conv-w1", pub: wPub},
		{name: "wit-dis", fam: "anthropic", conv: "conv-dis", pub: disPub},
		{name: "wit-dis-cousin", fam: "openai", conv: "conv-dis-cousin", src: "conv-dis", root: "conv-dis", pub: disCousinPub},
		{name: "wit-fresh", fam: "meta", conv: "conv-fresh", pub: freshPub},
		{name: "wit-samefam", fam: "anthropic", conv: "conv-samefam", pub: sameFamPub},
		{name: "coordinator", fam: "google", conv: "conv-coord", pub: coordPub, crd: true},
	}

	directMgr := NewV3CausalSoDManager(pol)
	v3TestRegisterActors(t, directMgr, actors...)
	for _, st := range []nex.StageArtifactEvent{
		{StageID: "e1", Generation: 1, WorkerID: wPub.ID()},
		{StageID: "e2", Generation: 2, ParentStageIDs: []string{"e1"}},
		{StageID: "e-dummy", Generation: 1, WorkerID: freshPub.ID()},
		{StageID: "e2-dummy", Generation: 2, ParentStageIDs: []string{"e-dummy"}},
	} {
		noErr(t, directMgr.AddStage(st), "AddStage", st.StageID)
	}
	reviewPolicy := nex.GradedReviewPolicy{MaxAllowedMajor: 1, BlockOnCritical: true, MinAverageScore: 0.80}
	wantTrue(t, !nex.SeverityMajor.IsBlocking(reviewPolicy), "precondition: SeverityMajor should not be blocking alone")
	noErr(t, directMgr.RecordReviewOutcome("e1", "wit-dis", false, nex.SeverityMajor, reviewPolicy), "RecordReviewOutcome")
	wantTrue(t, errors.Is(directMgr.RecordReviewOutcome("e1", "wit-fresh", true, nex.SeverityBlocking, reviewPolicy), nex.ErrProtocolV3Review), "SeverityBlocking+Approve=true must fail")
	for _, tc := range []struct{ stage, actor string }{{"e2", "wit-dis"}, {"e2-dummy", "wit-dis"}, {"e2", "wit-dis-cousin"}} {
		wantTrue(t, errors.Is(directMgr.AdmitWorker(tc.stage, tc.actor), nex.ErrDissentSeizeViolation), "unilateral seize (%s,%s)", tc.stage, tc.actor)
	}

	makeSpec := func(m *V3CausalSoDManager) nex.ProtocolSpecV3 {
		return v3TestSpec("proto-v3-anti-dissent-major", "run-1", "", m.Participants(), []nex.StageSpec{
			{ID: "stage_review", Kind: nex.StageKindReview, Entry: true, AllowedWorkers: []string{wPub.ID()}, AllowedWitnesses: []string{disPub.ID()}, AllowedDeciders: []string{coordPub.ID()}, Quorum: &nex.WitnessQuorum{RequiredM: 1, TotalN: 1}},
			{ID: "stage_remed", Kind: nex.StageKindWork, Terminal: true, AllowedWorkers: []string{disPub.ID()}, AllowedWitnesses: []string{freshPub.ID()}, AllowedDeciders: []string{coordPub.ID()}, Quorum: &nex.WitnessQuorum{RequiredM: 1, TotalN: 1}},
		}, []nex.TransitionRule{{From: "stage_review", To: "stage_remed", Condition: nex.TransitionOnRejected}}, reviewPolicy, m.Validator())
	}
	liveMgr := NewV3CausalSoDManager(pol)
	v3TestRegisterActors(t, liveMgr, actors...)
	noErr(t, liveMgr.AddStage(nex.StageArtifactEvent{StageID: "stage_review", Generation: 1}), "add stage_review")
	noErr(t, liveMgr.AddStage(nex.StageArtifactEvent{StageID: "stage_remed", Generation: 2, ParentStageIDs: []string{"stage_review"}}), "add stage_remed")

	spec := makeSpec(liveMgr)
	specDigest, _ := spec.Digest()
	rep1, _ := nex.SignStageReport(wID, nex.StageReport{ProtocolID: spec.ProtocolID, SpecDigest: specDigest, StageID: "stage_review", ModelFamily: "google", Digest: nex.Hash("work-1"), SubmittedAt: 10})
	noErr(t, liveMgr.AdmitStageReport(spec, rep1), "AdmitStageReport(rep1)")
	majorReject := v3TestSignedGradedReview(t, spec, disID, "stage_review", rep1.Digest, "anthropic", nex.SeverityMajor, false, 0.2, "major defect")
	noErr(t, liveMgr.AdmitGradedReview(spec, majorReject), "AdmitGradedReview")
	trRej, _ := nex.SignStageTransition(coordID, nex.StageTransitionRecord{ProtocolID: spec.ProtocolID, SpecDigest: specDigest, FromStage: "stage_review", ToStage: "stage_remed", Condition: nex.TransitionOnRejected, Timestamp: 15})
	noErr(t, liveMgr.AdmitStageTransition(spec, trRej), "AdmitStageTransition")
	repSeize, _ := nex.SignStageReport(disID, nex.StageReport{ProtocolID: spec.ProtocolID, SpecDigest: specDigest, StageID: "stage_remed", ModelFamily: "anthropic", Digest: nex.Hash("seize-patch"), SubmittedAt: 20})
	wantTrue(t, errors.Is(liveMgr.AdmitStageReport(spec, repSeize), nex.ErrDissentSeizeViolation), "unilateral AdmitStageReport should fail")
	freshApprove := v3TestSignedGradedReview(t, spec, freshID, "stage_remed", repSeize.Digest, "meta", nex.SeverityAdvisory, true, 0.96, "verified fix")
	transcript := nex.ProtocolV3Transcript{
		ProtocolID: spec.ProtocolID,
		Stages: []nex.StageExecution{
			{StageID: "stage_review", Report: &rep1, Reviews: []nex.GradedReview{majorReject}, Status: nex.QuorumRejected},
			{StageID: "stage_remed", Report: &repSeize, Reviews: []nex.GradedReview{freshApprove}, Status: nex.QuorumAccepted},
		},
		Transitions: []nex.StageTransitionRecord{trRej},
	}

	freshMgr := NewV3CausalSoDManager(pol)
	v3TestRegisterActors(t, freshMgr, actors...)
	for name, err := range map[string]error{"live": liveMgr.VerifyTranscriptAndProof(spec, transcript), "fresh": freshMgr.VerifyTranscriptAndProof(makeSpec(freshMgr), transcript)} {
		wantTrue(t, errors.Is(err, nex.ErrProtocolV3SoD) && errors.Is(err, nex.ErrDissentSeizeViolation), "%s VerifyTranscriptAndProof err = %v", name, err)
	}

	remedStage := nex.StageArtifactEvent{StageID: "stage_remed", Generation: 2, ParentStageIDs: []string{"stage_review"}}
	noErr(t, drop(liveMgr.AuthorizeCoordinatorRemediation("stage_review", &remedStage, coordID.Signing, "coordinator", "wit-dis")), "AuthorizeCoordinatorRemediation")
	for _, badRev := range []string{"wit-samefam", "wit-dis"} {
		wantTrue(t, errors.Is(liveMgr.AdmitReviewer("stage_remed", badRev), nex.ErrDissentSeizeViolation), "reviewer %s must fail", badRev)
	}
	noErr(t, liveMgr.AdmitStageReport(spec, repSeize), "authorized AdmitStageReport")
	noErr(t, liveMgr.AdmitGradedReview(spec, freshApprove), "AdmitGradedReview(fresh)")
	noErr(t, liveMgr.VerifyTranscriptAndProof(spec, transcript), "VerifyTranscriptAndProof")
	noErr(t, liveMgr.VerifyProofBundle(), "VerifyProofBundle")
}

func TestV3CausalSoD_KeyRotationPuppetAccordVoterRejected(t *testing.T) {
	ids, pubs := v3TestNewIdentities(t, 8)
	coordID, rotIDs := ids[4], ids[5:8]
	wPub, disPub, freshPub, decPub, coordPub, rotPubs := pubs[0], pubs[1], pubs[2], pubs[3], pubs[4], pubs[5:8]

	remTask := nex.TaskSpec{
		GoalID: nex.Hash("remediation-goal"), Nonce: "rem-puppet-check", Purpose: "Authorize remediation", Scope: "remed/v3",
		SpecificationHash: nex.Hash("spec"), AcceptanceHash: nex.Hash("acc"), FailurePolicyHash: nex.Hash("fail"),
		Authority: rotPubs[0], Outputs: []string{"patch"}, FailureOutputs: []string{"diag"},
	}
	remSpec := nex.PublicAccordV3Spec{
		WireGeneration:         nex.WireGenerationV3,
		WireSchema:             nex.WireSchemaV3,
		WireKind:               nex.WireKindAccordPublicV3,
		AccordID:               nex.Hash("accord-puppet-1"),
		Nonce:                  "accord-puppet-1",
		Purpose:                "Remediation Accord vote",
		Scope:                  "remed/v3",
		PolicyHash:             nex.Hash("policy"),
		Privacy:                nex.BallotPrivacyPublic,
		Participants:           rotPubs,
		FreezeAuthority:        rotPubs[0].ID(),
		ResolveAuthorities:     []string{rotPubs[0].ID()},
		Voters:                 []nex.TwoPhaseVoter{{Actor: rotPubs[0].ID(), Weight: 1, DomainRoles: []string{"r1"}}, {Actor: rotPubs[1].ID(), Weight: 1, DomainRoles: []string{"r2"}}, {Actor: rotPubs[2].ID(), Weight: 1, DomainRoles: []string{"r3"}}},
		GenesisOptions:         []nex.AccordOption{{ID: "opt-rem", Title: "Authorize", Priority: 1, Binding: nex.OptionBinding{Kind: nex.BindingTaskSpec, TaskSpec: &remTask}}, {ID: "opt-deny", Title: "Deny", Priority: 2, Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "refuse", ActionHash: nex.Hash("deny")}}},
		MaxOptions:             2,
		VoteCloseAt:            100,
		ResolveByAt:            200,
		BallotMode:             nex.BallotApproval,
		MinParticipationCount:  3,
		MinParticipationWeight: 3,
		MinApprovalCount:       2,
		MinApprovalWeight:      2,
		TieBreak:               nex.TieBreakLowestPriority,
	}
	acc, err := nex.NewPublicAccordV3(remSpec)
	noErr(t, err, "NewPublicAccordV3")
	propDigest := acc.ProposalStateDigest()
	for i := range 3 {
		ballot, bErr := nex.SignPublicAccordV3Ballot(
			rotIDs[i],
			remSpec,
			propDigest,
			1,
			map[string]nex.BallotPosition{"opt-rem": nex.BallotApprove},
			nex.Hash(fmt.Sprintf("ok%d", i+1)),
			int64(2+i),
		)
		noErr(t, bErr, "SignPublicAccordV3Ballot")
		noErr(t, acc.CastBallot(ballot), "PublicAccordV3.CastBallot")
	}
	out, err := acc.Resolve(rotIDs[0], nex.Hash("decided"), 10)
	noErr(t, err, "PublicAccordV3.Resolve")
	accAuth, err := nex.NewAccordRemediationAuthorization("e2", "e1", disPub.ID(), coordPub.ID(), coordID.Signing, nex.AccordRemediationProof{
		Bundle: nex.NewV3PublicAccordExportBundle(acc.Bundle()), ExpectedAccordID: remSpec.AccordID, ExpectedHead: out.Head, Task: remTask,
	})
	noErr(t, err, "NewAccordRemediationAuthorization")

	type pin struct {
		id  string
		pub ed25519.PublicKey
	}
	for _, tc := range []struct {
		name string
		pins []pin
		want error
	}{
		{"unpinned_puppet", nil, nex.ErrDissentSeizeViolation},
		{"partial_pinned", []pin{{rotPubs[0].ID(), rotPubs[0].Signing}, {rotPubs[1].ID(), rotPubs[1].Signing}}, nex.ErrDissentSeizeViolation},
		{"key_mismatch_tainted", []pin{{rotPubs[0].ID(), rotPubs[0].Signing}, {rotPubs[1].ID(), rotPubs[1].Signing}, {rotPubs[2].ID(), disPub.Signing}}, nex.ErrDissentSeizeViolation},
		{"all_pinned_valid", []pin{{rotPubs[0].ID(), rotPubs[0].Signing}, {rotPubs[1].ID(), rotPubs[1].Signing}, {rotPubs[2].ID(), rotPubs[2].Signing}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := NewV3CausalSoDManager(nex.CausalSoDPolicy{
				RequireCrossFamilyRemediation: true,
				TrustedAuthorizers:            map[string]ed25519.PublicKey{coordPub.ID(): slices.Clone(coordPub.Signing)},
			})
			v3TestRegisterActors(t, mgr,
				v3TestActor{name: "w1", fam: "google", conv: "conv-w1", pub: wPub},
				v3TestActor{name: "wit-dis", fam: "anthropic", conv: "conv-dis", pub: disPub},
				v3TestActor{name: "wit-fresh", fam: "openai", conv: "conv-fresh", pub: freshPub},
				v3TestActor{name: "decider", fam: "meta", conv: "conv-dec", pub: decPub},
				v3TestActor{name: "coordinator", fam: "google", conv: "conv-coord", pub: coordPub, crd: true},
			)
			noErr(t, mgr.AddStage(nex.StageArtifactEvent{StageID: "e1", Generation: 1, WorkerID: wPub.ID(), Reviewers: []string{disPub.ID()}, Deciders: []string{decPub.ID()}, BlockingDissenters: []string{disPub.ID()}}), "AddStage(e1)")
			for _, p := range tc.pins {
				noErr(t, mgr.AddTrustedAccordVoter(p.id, p.pub), "AddTrustedAccordVoter")
			}
			remed := nex.StageArtifactEvent{StageID: "e2", Generation: 2, ParentStageIDs: []string{"e1"}, Reviewers: []string{freshPub.ID()}, Deciders: []string{decPub.ID()}}
			err := mgr.AuthorizeRemediation("e1", &remed, *accAuth)
			if tc.want != nil {
				wantTrue(t, errors.Is(err, tc.want), "%s err = %v, want %v", tc.name, err, tc.want)
				return
			}
			noErr(t, err, tc.name)
			noErr(t, mgr.VerifyProofBundle(), "VerifyProofBundle")
		})
	}
}

func TestV3CausalSoD_ConcurrentRaceAndImmutableIdentity(t *testing.T) {
	_, pubs := v3TestNewIdentities(t, 5)
	wPub, wForkPub, rPub, dPub, rotPub := pubs[0], pubs[1], pubs[2], pubs[3], pubs[4]

	mgr := NewV3CausalSoDManager()
	v3TestRegisterActors(t, mgr,
		v3TestActor{name: "w1", fam: "google", conv: "conv-w1", pub: wPub},
		v3TestActor{name: "w1-fork", fam: "anthropic", conv: "conv-w1-f", src: "conv-w1", root: "conv-w1", pub: wForkPub},
		v3TestActor{name: "r1", fam: "anthropic", conv: "conv-r1", pub: rPub},
		v3TestActor{name: "d1", fam: "openai", conv: "conv-d1", pub: dPub},
	)
	noErr(t, mgr.AddStage(nex.StageArtifactEvent{StageID: "s1", Generation: 1, WorkerID: wPub.ID()}), "AddStage")
	noErr(t, mgr.AdmitReviewer("s1", "r1"), "AdmitReviewer")
	noErr(t, mgr.AdmitDecider("s1", "d1"), "AdmitDecider")
	wantTrue(t, errors.Is(mgr.EnsureActor(nex.ActorIdentity{ID: wPub.ID(), PubKey: slices.Clone(rotPub.Signing), ConvID: "conv-w1"}), nex.ErrCausalSoDViolation), "mutating actor PubKey must fail")

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if writers, err := mgr.CausalWriters("s1"); err != nil || !slices.Contains(writers, wForkPub.ID()) {
				errs <- fmt.Errorf("g=%d CausalWriters err=%v writers=%v", idx, err, writers)
			} else if !mgr.AreForkTainted("w1", "w1-fork") {
				errs <- fmt.Errorf("g=%d expected fork taint", idx)
			} else if _, err := mgr.ForkTaintClosure("w1"); err != nil {
				errs <- fmt.Errorf("g=%d ForkTaintClosure: %v", idx, err)
			} else if err := mgr.VerifyProofBundle(); err != nil {
				errs <- fmt.Errorf("g=%d VerifyProofBundle: %v", idx, err)
			} else if err := mgr.AdmitReviewer("s1", "w1-fork"); !errors.Is(err, nex.ErrForkTaintViolation) {
				errs <- fmt.Errorf("g=%d AdmitReviewer(w1-fork) err=%v", idx, err)
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestV3CausalSoD_SubleaseDeciderVaultRegistration(t *testing.T) {
	wantTrue(t, v3.SubleaseDeciderVaultKey == "_sublease_decider", "SubleaseDeciderVaultKey=%q", v3.SubleaseDeciderVaultKey)
	wantTrue(t, v3.SubleaseDeciderVaultKey == subleaseDeciderVaultKey,
		"SubleaseDeciderVaultKey=%q subleaseDeciderVaultKey=%q", v3.SubleaseDeciderVaultKey, subleaseDeciderVaultKey)

	t.Run("child_swarm_cached_preclaim_and_tree_builders", func(t *testing.T) {
		f0 := newTestHarness(t, withNoLS()).initSwarm("conv-coord-decider-0", "V3 CausalSoD Sublease Decider", "Verify _sublease_decider registration across V3 paths", func(r *InitSwarmRequest) {
			r.AutoSettle, r.AutoDepthDecay = true, boolPtr(false)
		})
		f0.spawn("w0", RoleWorker, "pro")
		f0.spawn("v-clean", RoleVerifier, "opus-high")
		f0.task("t0_delegate", "Root delegated task", func(r *CreateTaskRequest) {
			r.OwnedPaths, r.Witnesses = []string{"internal/swarm"}, []string{"v-clean"}
		})
		f0.claim("t0_delegate", "w0", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v-clean"} })

		f1 := f0.sprout("w0", "t0_delegate", "Child Sublease Swarm", func(r *InitSwarmRequest) {
			r.PathEnvelope, r.AutoSettle, r.AutoDepthDecay = []string{"internal/swarm"}, true, boolPtr(false)
		})
		w1 := f1.spawn("w1", RoleWorker, "pro")
		f1.spawn("wit1", RoleVerifier, "opus-high")
		f1.task("t1_child", "Child task with witness review", func(r *CreateTaskRequest) {
			r.OwnedPaths, r.Witnesses = []string{"internal/swarm"}, []string{"wit1"}
		})

		ls0 := f0.live()
		rootCoordPub, rootOK, rootErr := ls0.vault.PublicKey(RoleCoordinator)
		noErr(t, rootErr, "root coordinator pubkey")
		wantTrue(t, rootOK, "missing root coordinator pubkey")
		rootCoordID := rootCoordPub.ID()

		ls1 := f1.live()
		_, preOK, preErr := ls1.vault.PublicKey(v3.SubleaseDeciderVaultKey)
		noErr(t, preErr, "pre-claim PublicKey(_sublease_decider)")
		wantTrue(t, !preOK, "_sublease_decider should not exist before child ClaimTask")

		// Cache ls1.v3CausalSoD BEFORE ClaimTask creates _sublease_decider.
		cachedMgr, err := f1.mgr.ensureV3CausalSoDMgr(ls1, f1.id)
		noErr(t, err, "pre-claim ensureV3CausalSoDMgr")
		ls1.v3Mu.Lock()
		cachedPtr := ls1.v3CausalSoD
		ls1.v3Mu.Unlock()
		wantTrue(t, cachedPtr != nil && cachedPtr == cachedMgr, "expected ls1.v3CausalSoD to be cached pre-claim")

		f1.claim("t1_child", "w1", func(r *ClaimTaskRequest) { r.Witnesses = []string{"wit1"} })
		dPub, dOK, dErr := ls1.vault.PublicKey(v3.SubleaseDeciderVaultKey)
		noErr(t, dErr, "post-claim PublicKey(_sublease_decider)")
		wantTrue(t, dOK && dPub.Validate() == nil, "missing valid post-claim _sublease_decider pubkey")
		dID := dPub.ID()
		wantTrue(t, dID != rootCoordID, "child _sublease_decider should have distinct ID from root coordinator")

		f1.report("w1", "t1_child", "child deliverable")
		// Exercises prepareAndRecordV3WitnessReview with cached ls1.v3CausalSoD from pre-claim.
		f1.review("wit1", "t1_child", false, "verified child deliverable")

		wantTrue(t, cachedMgr.ResolveActorID(v3.SubleaseDeciderVaultKey) == dID,
			"cachedMgr.ResolveActorID(%q) = %q, want %q", v3.SubleaseDeciderVaultKey, cachedMgr.ResolveActorID(v3.SubleaseDeciderVaultKey), dID)
		cachedPub, ok := cachedMgr.PublicForActor(v3.SubleaseDeciderVaultKey)
		wantTrue(t, ok && cachedPub.ID() == dID && bytes.Equal(cachedPub.Signing, dPub.Signing),
			"cachedMgr.PublicForActor(_sublease_decider) mismatch: ok=%v got=%s want=%s", ok, cachedPub.ID(), dID)

		// 1. Direct SyncFromSwarm on a fresh manager.
		ls1.mu.RLock()
		snap1 := ls1.snapshotLocked()
		v1, pv1 := ls1.vault, ls1.verifierPoolVault
		ls1.mu.RUnlock()
		syncMgr := NewV3CausalSoDManager()
		noErr(t, syncMgr.SyncFromSwarm(snap1, v1, pv1), "SyncFromSwarm(child)")
		wantTrue(t, syncMgr.ResolveActorID(v3.SubleaseDeciderVaultKey) == dID,
			"syncMgr.ResolveActorID(%q) = %q, want %q", v3.SubleaseDeciderVaultKey, syncMgr.ResolveActorID(v3.SubleaseDeciderVaultKey), dID)
		syncPub, ok := syncMgr.PublicForActor(v3.SubleaseDeciderVaultKey)
		wantTrue(t, ok && bytes.Equal(syncPub.Signing, dPub.Signing), "syncMgr.PublicForActor mismatch")
		noErr(t, syncMgr.AddStage(nex.StageArtifactEvent{StageID: "stage-sync-decider", Generation: 1, WorkerID: w1.PublicID}), "syncMgr.AddStage")
		noErr(t, syncMgr.AdmitDecider("stage-sync-decider", v3.SubleaseDeciderVaultKey), "syncMgr.AdmitDecider")
		syncBundle, err := syncMgr.ExportProofBundle()
		noErr(t, err, "syncMgr.ExportProofBundle")
		assertCausalActor(t, syncBundle.Actors, dID, dPub.Signing, false)

		// 2. CollectTreeLineageActorsAndEdges & NewV3CausalSoDManager.
		actors, pubsByID, _, err := f0.mgr.CollectTreeLineageActorsAndEdges(f1.id, "")
		noErr(t, err, "CollectTreeLineageActorsAndEdges")
		assertCausalActor(t, actors, dID, dPub.Signing, false)
		assertCausalActor(t, actors, rootCoordID, rootCoordPub.Signing, true)
		linPub, hasLinPub := pubsByID[dID]
		wantTrue(t, hasLinPub && bytes.Equal(linPub.Signing, dPub.Signing), "pubsByID missing _sublease_decider %s", dID)

		treeMgr, err := f0.mgr.NewV3CausalSoDManager(f1.id)
		noErr(t, err, "NewV3CausalSoDManager(child)")
		treePub, ok := treeMgr.PublicForActor(dID)
		wantTrue(t, ok && bytes.Equal(treePub.Signing, dPub.Signing), "treeMgr.PublicForActor missing %s", dID)
		noErr(t, treeMgr.AddStage(nex.StageArtifactEvent{StageID: "stage-tree-decider", Generation: 1, WorkerID: w1.PublicID}), "treeMgr.AddStage")
		noErr(t, treeMgr.AdmitDecider("stage-tree-decider", dID), "treeMgr.AdmitDecider")
		treeBundle, err := treeMgr.ExportProofBundle()
		noErr(t, err, "treeMgr.ExportProofBundle")
		assertCausalActor(t, treeBundle.Actors, dID, dPub.Signing, false)
		assertCausalActor(t, treeBundle.Actors, rootCoordID, rootCoordPub.Signing, true)

		// 3. BuildSwarmCausalSoD.
		builtMgr, err := f0.mgr.BuildSwarmCausalSoD(f1.id)
		noErr(t, err, "BuildSwarmCausalSoD(child)")
		noErr(t, builtMgr.VerifyProofBundle(), "builtMgr.VerifyProofBundle")
		wantTrue(t, builtMgr.ResolveActorID(v3.SubleaseDeciderVaultKey) == dID,
			"builtMgr.ResolveActorID(%q) = %q, want %q", v3.SubleaseDeciderVaultKey, builtMgr.ResolveActorID(v3.SubleaseDeciderVaultKey), dID)
		builtPub, ok := builtMgr.PublicForActor(v3.SubleaseDeciderVaultKey)
		wantTrue(t, ok && bytes.Equal(builtPub.Signing, dPub.Signing), "builtMgr.PublicForActor missing _sublease_decider")
		noErr(t, builtMgr.AddStage(nex.StageArtifactEvent{StageID: "stage-built-decider", Generation: 1, WorkerID: w1.PublicID}), "builtMgr.AddStage")
		noErr(t, builtMgr.AdmitDecider("stage-built-decider", v3.SubleaseDeciderVaultKey), "builtMgr.AdmitDecider")
	})

	t.Run("direct_witness_review_and_coordinator_collision_preservation", func(t *testing.T) {
		f := newTestHarness(t, withNoLS()).initSwarm("conv-coord-decider-coll", "Direct Review & Collision Guard", "Verify prepareAndRecordV3WitnessReview and root coordinator preservation", func(r *InitSwarmRequest) {
			r.AutoSettle, r.AutoDepthDecay = true, boolPtr(false)
		})
		w := f.spawn("w-direct", RoleWorker, "pro")
		wit := f.spawn("wit-direct", RoleVerifier, "opus-high")
		f.task("t_direct", "Direct witness review task", func(r *CreateTaskRequest) {
			r.OwnedPaths, r.Witnesses = []string{"internal/swarm"}, []string{"wit-direct"}
		})
		f.claim("t_direct", "w-direct", func(r *ClaimTaskRequest) { r.Witnesses = []string{"wit-direct"} })
		rec := f.report("w-direct", "t_direct", "deliverable")

		ls := f.live()
		coordIdentity, coordPub, ok, err := ls.vault.Identity(RoleCoordinator)
		noErr(t, err, "coordinator vault identity")
		wantTrue(t, ok, "missing coordinator identity")
		wPub, wOK, wErr := ls.vault.PublicKey("w-direct")
		noErr(t, wErr, "worker pub")
		wantTrue(t, wOK, "missing worker pub")
		witPub, witOK, witErr := ls.vault.PublicKey("wit-direct")
		noErr(t, witErr, "witness pub")
		wantTrue(t, witOK, "missing witness pub")

		// Subcase A: direct prepareAndRecordV3WitnessReview with distinct deciderPub not in vault (bypasses SyncFromSwarm).
		_, extraDeciderPub := v3TestIdentity(t)
		sodMgr, err := f.mgr.ensureV3CausalSoDMgr(ls, f.id)
		noErr(t, err, "ensureV3CausalSoDMgr")
		baseParams := v3WitnessReviewParams{
			swarmID:       f.id,
			caller:        "wit-direct",
			witVault:      ls.vault,
			witPub:        witPub,
			witFamily:     resolveMemberModelFamily(wit),
			workerName:    rec.Assignee,
			workerPub:     wPub,
			workerPubID:   w.PublicID,
			workerFamily:  resolveMemberModelFamily(w),
			coordPub:      coordPub,
			deciderPub:    extraDeciderPub,
			witPubByName:  map[string]nex.Public{"wit-direct": witPub},
			reqWitnesses:  []string{"wit-direct"},
			taskName:      "t_direct",
			taskPurpose:   rec.Purpose,
			protoID:       rec.ProtocolID,
			stageID:       nonEmpty(rec.CausalStageID, "t_direct"),
			generation:    max(int(rec.Generation), 1),
			reportHash:    rec.ReportHash,
			reportSummary: rec.ReportSummary,
			dissentPolicy: rec.DissentPolicy,
			dissent:       false,
			severity:      nex.SeverityMinor,
			score:         1.0,
			assessment:    "approved",
		}
		res, err := f.mgr.prepareAndRecordV3WitnessReview(ls, baseParams)
		noErr(t, err, "prepareAndRecordV3WitnessReview(distinct unvaulted deciderPub)")
		wantTrue(t, res != nil && !res.blocking, "unexpected blocking result")
		wantTrue(t, sodMgr.ResolveActorID(v3.SubleaseDeciderVaultKey) == extraDeciderPub.ID(),
			"expected _sublease_decider registered as %s, got %s", extraDeciderPub.ID(), sodMgr.ResolveActorID(v3.SubleaseDeciderVaultKey))

		// Subcase B: deciderPub == coordPub across CollectTreeLineageActorsAndEdges, SyncFromSwarm, and prepareAndRecordV3WitnessReview
		// must preserve root coordinator's IsCoordinator=true and avoid clobbering nameToID.
		fSame := newTestHarness(t, withNoLS()).initSwarm("conv-coord-same", "Root Collision Guard", "Preserve coordinator on _sublease_decider collision", func(r *InitSwarmRequest) {
			r.AutoSettle, r.AutoDepthDecay = true, boolPtr(false)
		})
		wSame := fSame.spawn("w-same", RoleWorker, "pro")
		witSame := fSame.spawn("wit-same", RoleVerifier, "opus-high")
		fSame.task("t_same", "Same-key collision task", func(r *CreateTaskRequest) {
			r.OwnedPaths, r.Witnesses = []string{"internal/swarm"}, []string{"wit-same"}
		})
		fSame.claim("t_same", "w-same", func(r *ClaimTaskRequest) { r.Witnesses = []string{"wit-same"} })
		recSame := fSame.report("w-same", "t_same", "same deliverable")

		lsSame := fSame.live()
		sameCoordID, sameCoordPub, ok, err := lsSame.vault.Identity(RoleCoordinator)
		noErr(t, err, "same coordinator identity")
		wantTrue(t, ok, "missing same coordinator identity")
		// Store root coordinator's identity under _sublease_decider in the vault to force collision.
		_, err = lsSame.vault.PutIdentity(v3.SubleaseDeciderVaultKey, sameCoordID)
		noErr(t, err, "PutIdentity(_sublease_decider)")
		_ = coordIdentity

		actorsSame, _, _, err := fSame.mgr.CollectTreeLineageActorsAndEdges(fSame.id, "")
		noErr(t, err, "CollectTreeLineageActorsAndEdges(collision)")
		assertCausalActor(t, actorsSame, sameCoordPub.ID(), sameCoordPub.Signing, true)

		lsSame.mu.RLock()
		snapSame := lsSame.snapshotLocked()
		vSame, pvSame := lsSame.vault, lsSame.verifierPoolVault
		lsSame.mu.RUnlock()
		syncSameMgr := NewV3CausalSoDManager()
		noErr(t, syncSameMgr.SyncFromSwarm(snapSame, vSame, pvSame), "SyncFromSwarm(collision)")
		wantTrue(t, syncSameMgr.ResolveActorID(RoleCoordinator) == sameCoordPub.ID(), "coordinator nameToID lost")
		wantTrue(t, syncSameMgr.ResolveActorID(v3.SubleaseDeciderVaultKey) == "", "collision should not alias _sublease_decider onto coordinator")
		syncSameBundle, err := syncSameMgr.ExportProofBundle()
		noErr(t, err, "syncSameMgr.ExportProofBundle")
		assertCausalActor(t, syncSameBundle.Actors, sameCoordPub.ID(), sameCoordPub.Signing, true)

		sameWPub, _, _ := lsSame.vault.PublicKey("w-same")
		sameWitPub, _, _ := lsSame.vault.PublicKey("wit-same")
		sameSodMgr, err := fSame.mgr.ensureV3CausalSoDMgr(lsSame, fSame.id)
		noErr(t, err, "ensureV3CausalSoDMgr(collision)")
		resSame, err := fSame.mgr.prepareAndRecordV3WitnessReview(lsSame, v3WitnessReviewParams{
			swarmID:       fSame.id,
			caller:        "wit-same",
			witVault:      lsSame.vault,
			witPub:        sameWitPub,
			witFamily:     resolveMemberModelFamily(witSame),
			workerName:    recSame.Assignee,
			workerPub:     sameWPub,
			workerPubID:   wSame.PublicID,
			workerFamily:  resolveMemberModelFamily(wSame),
			coordPub:      sameCoordPub,
			deciderPub:    sameCoordPub,
			witPubByName:  map[string]nex.Public{"wit-same": sameWitPub},
			reqWitnesses:  []string{"wit-same"},
			taskName:      "t_same",
			taskPurpose:   recSame.Purpose,
			protoID:       recSame.ProtocolID,
			stageID:       nonEmpty(recSame.CausalStageID, "t_same"),
			generation:    max(int(recSame.Generation), 1),
			reportHash:    recSame.ReportHash,
			reportSummary: recSame.ReportSummary,
			dissentPolicy: recSame.DissentPolicy,
			dissent:       false,
			severity:      nex.SeverityMinor,
			score:         1.0,
			assessment:    "approved",
		})
		noErr(t, err, "prepareAndRecordV3WitnessReview(deciderPub==coordPub)")
		wantTrue(t, resSame != nil && !resSame.blocking, "unexpected blocking result on collision check")
		wantTrue(t, sameSodMgr.ResolveActorID(RoleCoordinator) == sameCoordPub.ID(), "coordinator nameToID lost after witness review")
		wantTrue(t, sameSodMgr.ResolveActorID(v3.SubleaseDeciderVaultKey) == "", "deciderPub==coordPub should not alias _sublease_decider")
		sameBundle, err := sameSodMgr.ExportProofBundle()
		noErr(t, err, "sameSodMgr.ExportProofBundle")
		assertCausalActor(t, sameBundle.Actors, sameCoordPub.ID(), sameCoordPub.Signing, true)
	})
}

func assertCausalActor(t *testing.T, actors []nex.ActorIdentity, id string, pub ed25519.PublicKey, wantCoord bool) {
	t.Helper()
	for _, a := range actors {
		if a.ID == id {
			wantTrue(t, bytes.Equal(a.PubKey, pub), "actor %s pubkey mismatch", id)
			wantTrue(t, a.IsCoordinator == wantCoord, "actor %s IsCoordinator = %v, want %v", id, a.IsCoordinator, wantCoord)
			return
		}
	}
	t.Fatalf("actor %s missing from CausalSoD actors (%d entries)", id, len(actors))
}
