package swarm

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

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

func v3TestApplyAccord(t *testing.T, acc *nex.Accord, id nex.Identity, pub nex.Public, scope, grant, action, reqID string, height uint64, fill func(*nex.AccordCommand)) string {
	t.Helper()
	cmd := acc.Prepare(pub.ID(), grant, scope, action, reqID, height)
	if fill != nil {
		fill(&cmd)
	}
	sig, err := nex.SignAccordCommand(id, cmd)
	noErr(t, err, "SignAccordCommand", action)
	head, err := acc.Apply(cmd, sig, height)
	noErr(t, err, "Accord.Apply", action)
	return head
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
	w0 := f0.spawn("w0", RoleWorker, "hydrogen-high")
	w0Fork1 := f0.spawn("w0-fork1", RoleWorker, "opus-high", func(r *SpawnMemberRequest) { r.ForkFrom = "w0" })
	w0Fork2 := f0.spawn("w0-fork2", RoleWorker, "opus-high", func(r *SpawnMemberRequest) { r.ForkFrom = "w0-fork1" })
	w0Sib := f0.spawn("w0-sib", RoleWorker, "hydrogen-high", func(r *SpawnMemberRequest) { r.ForkFrom = "w0" })
	vClean := f0.spawn("v-clean", RoleVerifier, "opus-high")

	f0.task("t0_delegate", "Root task", func(r *CreateTaskRequest) {
		r.OwnedPaths, r.Witnesses = []string{"internal/swarm"}, []string{"v-clean"}
	})
	f0.claim("t0_delegate", "w0", func(r *ClaimTaskRequest) { r.Witnesses = []string{"v-clean"} })

	f1 := f0.sprout("w0", "t0_delegate", "S1 Child", func(r *InitSwarmRequest) {
		r.PathEnvelope, r.AutoSettle, r.AutoDepthDecay = []string{"internal/swarm"}, true, boolPtr(false)
	})
	f1.spawn("w1", RoleWorker, "hydrogen-high")
	f1.task("t1_delegate", "Child task", func(r *CreateTaskRequest) { r.OwnedPaths = []string{"internal/swarm"} })
	f1.claim("t1_delegate", "w1")

	f2 := f1.sprout("w1", "t1_delegate", "S2 Grandchild", func(r *InitSwarmRequest) {
		r.PathEnvelope, r.AutoSettle, r.AutoDepthDecay = []string{"internal/swarm"}, true, boolPtr(false)
	})
	w2 := f2.spawn("w2", RoleWorker, "hydrogen-high")
	s2Decider := f2.spawn("s2-decider", RoleOperator, "hydrogen-high")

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
	acc, err := nex.NewAccord(nex.AccordSpec{
		Version: nex.AccordVersion, Nonce: "accord-puppet-1", Purpose: "Remediation Accord vote", Scope: "remed/v3", PolicyHash: nex.Hash("policy"),
		Participants: rotPubs,
		Roles: []nex.AccordRoleGrant{
			{ID: "g1", Actor: rotPubs[0].ID(), Scope: "remed/v3", DomainRoles: []string{"r1"}, Permissions: []nex.AccordPermission{nex.AccordPermitVote, nex.AccordPermitResolve}, Weight: 1, ExpiresAtHeight: 20, LimitsHash: nex.Hash("l1")},
			{ID: "g2", Actor: rotPubs[1].ID(), Scope: "remed/v3", DomainRoles: []string{"r2"}, Permissions: []nex.AccordPermission{nex.AccordPermitVote}, Weight: 1, ExpiresAtHeight: 20, LimitsHash: nex.Hash("l2")},
			{ID: "g3", Actor: rotPubs[2].ID(), Scope: "remed/v3", DomainRoles: []string{"r3"}, Permissions: []nex.AccordPermission{nex.AccordPermitVote}, Weight: 1, ExpiresAtHeight: 20, LimitsHash: nex.Hash("l3")},
		},
		Options: []nex.AccordOption{
			{ID: "opt-rem", Title: "Authorize", Priority: 1, Binding: nex.OptionBinding{Kind: nex.BindingTaskSpec, TaskSpec: &remTask}},
			{ID: "opt-deny", Title: "Deny", Priority: 2, Binding: nex.OptionBinding{Kind: nex.BindingDisposition, Disposition: "refuse", ActionHash: nex.Hash("deny")}},
		},
		VoteByHeight: 10, ResolveByHeight: 20, MaxEvents: 32,
		Rules: nex.DecisionRules{BallotMode: nex.BallotApproval, MinParticipationCount: 3, MinParticipationWeight: 3, MinApprovalCount: 2, MinApprovalWeight: 2, Veto: nex.VetoPolicy{Mode: nex.VetoDisabled}, TieBreak: nex.TieBreakLowestPriority},
	})
	noErr(t, err, "NewAccord")
	for i := range 3 {
		v3TestApplyAccord(t, acc, rotIDs[i], rotPubs[i], "remed/v3", fmt.Sprintf("g%d", i+1), "vote", fmt.Sprintf("v%d", i+1), uint64(2+i), func(c *nex.AccordCommand) {
			c.Vote = &nex.VotePayload{OptionID: "opt-rem", Position: nex.BallotApprove, RationaleHash: nex.Hash(fmt.Sprintf("ok%d", i+1))}
		})
	}
	head := v3TestApplyAccord(t, acc, rotIDs[0], rotPubs[0], "remed/v3", "g1", "resolve", "res-1", 10, func(c *nex.AccordCommand) {
		c.Resolve = &nex.ResolvePayload{ReasonHash: nex.Hash("decided")}
	})
	accAuth, err := nex.NewAccordRemediationAuthorization("e2", "e1", disPub.ID(), coordPub.ID(), coordID.Signing, nex.AccordRemediationProof{
		Bundle: acc.Bundle(), ExpectedAccordID: acc.View().ID, ExpectedHead: head, Task: remTask,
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
