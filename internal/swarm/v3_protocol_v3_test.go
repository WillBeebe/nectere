package swarm

import (
	"crypto/ed25519"
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func setupSpeculativeTestSess(t *testing.T, id, nonce string, strictDecider bool, actors []v3TestActor, w1Pub, w2Pub, decPub nex.Public) (*V3CausalSoDManager, *V3ProtocolSession) {
	t.Helper()
	mgr := NewV3CausalSoDManager()
	v3TestRegisterActors(t, mgr, actors...)
	stage := nex.StageSpec{ID: "stage_hedge", Kind: nex.StageKindSpeculative, Entry: true, Terminal: true, MaxSpeculativeAttempts: 3, AllowedWorkers: []string{w1Pub.ID(), w2Pub.ID()}}
	if strictDecider {
		stage.AllowedDeciders = []string{decPub.ID()}
	}
	sess, err := NewV3ProtocolSession(v3TestSpec(id, nonce, "", mgr.Participants(), []nex.StageSpec{stage}, nil, nex.GradedReviewPolicy{}, nil), mgr)
	noErr(t, err, "NewV3ProtocolSession")
	return mgr, sess
}

func TestV3ProtocolV3_WitnessQuorumGradedReviewsAndChallengeDigest(t *testing.T) {
	ids, pubs := v3TestNewIdentities(t, 5)
	wID, wit1ID, wit2ID, wit3ID := ids[0], ids[1], ids[2], ids[3]
	wPub, wit1Pub, wit2Pub, wit3Pub, decPub := pubs[0], pubs[1], pubs[2], pubs[3], pubs[4]

	sodMgr := NewV3CausalSoDManager()
	v3TestRegisterActors(t, sodMgr,
		v3TestActor{name: "worker", fam: "google", conv: "q-w", pub: wPub},
		v3TestActor{name: "wit1", fam: "anthropic", conv: "q-w1", pub: wit1Pub},
		v3TestActor{name: "wit2", fam: "openai", conv: "q-w2", pub: wit2Pub},
		v3TestActor{name: "wit3", fam: "google", conv: "q-w3", pub: wit3Pub},
		v3TestActor{name: "decider", fam: "deepseek", conv: "q-dec", pub: decPub, crd: true},
	)

	for _, raw := range []string{"advisory", " MINOR ", "Major", "critical", "blocking"} {
		noErr(t, drop(NormalizeV3ReviewSeverity(raw)), "NormalizeV3ReviewSeverity", raw)
	}
	wantTrue(t, errors.Is(drop(NormalizeV3ReviewSeverity("bogus")), nex.ErrProtocolV3Review), "bogus severity should fail")

	policy := nex.GradedReviewPolicy{MaxAllowedMajor: 1, BlockOnCritical: true, MinAverageScore: 0.85}
	quorum := nex.WitnessQuorum{RequiredM: 2, TotalN: 3, RequiredFamilies: 2, RequireStrictCrossFamily: true}
	spec, err := BuildV3SingleStageReviewSpec(
		"proto-v3-quorum-suite", "nonce-run-1", "Verify 2-of-3 graded review quorum", "review_stage",
		sodMgr.Participants(), []string{wPub.ID()}, []string{wit1Pub.ID(), wit2Pub.ID(), wit3Pub.ID()}, []string{decPub.ID()},
		quorum, policy, sodMgr,
	)
	noErr(t, err, "BuildV3SingleStageReviewSpec")
	digest := nex.Hash("deliverable-v3")

	for _, bad := range []V3GradedReviewInput{
		{StageID: "review_stage", TargetDigest: digest, ModelFamily: "anthropic", Severity: nex.SeverityBlocking, Approve: true, Score: 0.9, Assessment: "invalid"},
		{StageID: "review_stage", TargetDigest: digest, ModelFamily: "anthropic", Severity: nex.SeverityAdvisory, Approve: true, Score: math.NaN(), Assessment: "nan"},
	} {
		wantTrue(t, errors.Is(drop(SignV3GradedReview(spec, wit1ID, bad)), nex.ErrProtocolV3Review), "expected ErrProtocolV3Review for %+v", bad)
	}

	r1Minor := v3TestSignedGradedReview(t, spec, wit1ID, "review_stage", digest, "anthropic", nex.SeverityMinor, true, 0.92, "minor nit")
	r2Advisory := v3TestSignedGradedReview(t, spec, wit2ID, "review_stage", digest, "openai", nex.SeverityAdvisory, true, 0.94, "clean")
	r1Major := v3TestSignedGradedReview(t, spec, wit1ID, "review_stage", digest, "anthropic", nex.SeverityMajor, true, 0.88, "major 1")
	r2Major := v3TestSignedGradedReview(t, spec, wit2ID, "review_stage", digest, "openai", nex.SeverityMajor, true, 0.88, "major 2")
	r1Crit := v3TestSignedGradedReview(t, spec, wit1ID, "review_stage", digest, "anthropic", nex.SeverityCritical, true, 0.90, "crit 1")
	r2Crit := v3TestSignedGradedReview(t, spec, wit2ID, "review_stage", digest, "openai", nex.SeverityCritical, true, 0.90, "crit 2")
	r3SameFam := v3TestSignedGradedReview(t, spec, wit3ID, "review_stage", digest, "google", nex.SeverityAdvisory, true, 0.99, "same family")

	isBlk, err := V3StageReviewIsBlocking(spec, "review_stage", r1Crit)
	wantTrue(t, err == nil && isBlk, "expected SeverityCritical blocking: %v err=%v", isBlk, err)

	for _, tc := range []struct {
		name       string
		reviews    []nex.GradedReview
		wantStatus nex.QuorumStatus
		wantReason string
		wantBlk    int
	}{
		{"early_settle", []nex.GradedReview{r1Minor, r2Advisory}, nex.QuorumAccepted, "", 0},
		{"major_limit", []nex.GradedReview{r1Major, r2Major}, nex.QuorumRejected, "major_severity_limit_exceeded", 0},
		{"critical_blocks", []nex.GradedReview{r1Crit, r2Crit}, nex.QuorumRejected, "", 2},
		{"strict_cross_family", []nex.GradedReview{r1Minor, r3SameFam}, nex.QuorumPending, "", 1},
	} {
		eval, err := EvaluateV3StageQuorum(spec, "review_stage", tc.reviews, "google")
		wantTrue(t, err == nil && eval.Status == tc.wantStatus && (tc.wantReason == "" || eval.Reason == tc.wantReason) && eval.BlockingCount == tc.wantBlk, "%s: eval=%+v err=%v", tc.name, eval, err)
	}

	specRun2 := spec
	specRun2.Nonce = "nonce-run-2"
	wantTrue(t, errors.Is(drop(EvaluateV3StageQuorum(specRun2, "review_stage", []nex.GradedReview{r1Minor, r2Advisory}, "google")), nex.ErrProtocolV3Review), "cross-Nonce replay must fail")
	blankTarget := r1Minor
	blankTarget.TargetDigest = ""
	wantTrue(t, errors.Is(drop(EvaluateV3StageQuorum(spec, "review_stage", []nex.GradedReview{blankTarget}, "google")), nex.ErrProtocolV3Review), "empty TargetDigest must fail")

	sess, err := NewV3ProtocolSession(spec, sodMgr)
	noErr(t, err, "NewV3ProtocolSession")
	noErr(t, drop(sess.SubmitStageReport(wID, "review_stage", digest, "deliverable", "google", 100)), "SubmitStageReport")
	noErr(t, drop(sess.SubmitGradedReview(r1Minor)), "SubmitGradedReview(r1)")
	eval2, err := sess.SubmitGradedReview(r2Advisory)
	wantTrue(t, err == nil && eval2.Status == nex.QuorumAccepted, "SubmitGradedReview(r2): eval=%+v err=%v", eval2, err)
	noErr(t, sess.VerifyTranscript(), "VerifyTranscript")
}

func TestV3ProtocolV3_SpeculativeHedgingWorkerPruneDenialAndWinnerRace(t *testing.T) {
	ids, pubs := v3TestNewIdentities(t, 6)
	w1ID, w2ID, w1ForkID, subDelID, nonDecID, decID := ids[0], ids[1], ids[2], ids[3], ids[4], ids[5]
	w1Pub, w2Pub, w1ForkPub, subDelPub, nonDecPub, decPub := pubs[0], pubs[1], pubs[2], pubs[3], pubs[4], pubs[5]

	regAttempts := func(sess *V3ProtocolSession) {
		t.Helper()
		for _, r := range []struct {
			id       nex.Identity
			att, fam string
		}{{w1ID, "att-w1", "google"}, {w2ID, "att-w2", "openai"}} {
			noErr(t, drop(sess.RegisterSpeculativeAttempt("stage_hedge", r.id, r.att, r.fam)), "RegisterSpeculativeAttempt")
			noErr(t, drop(sess.SubmitSpeculativeReport("stage_hedge", r.id, r.att, nex.Hash(r.att), r.att)), "SubmitSpeculativeReport")
		}
	}

	openMgr, openSess := setupSpeculativeTestSess(t, "proto-v3-speculative-open", "hedge-open-1", false, []v3TestActor{
		{name: "w1", fam: "google", conv: "sp-w1", pub: w1Pub},
		{name: "w2", fam: "openai", conv: "sp-w2", pub: w2Pub},
		{name: "w1-fork", fam: "anthropic", conv: "sp-w1-fork", src: "sp-w1", root: "sp-w1", pub: w1ForkPub},
		{name: "sub-del", fam: "meta", conv: "sp-subdel", pub: subDelPub},
		{name: "non-dec", fam: "meta", conv: "sp-nondec", pub: nonDecPub},
		{name: "decider", fam: "deepseek", conv: "sp-dec", pub: decPub, crd: true},
	}, w1Pub, w2Pub, decPub)
	noErr(t, openMgr.AddSubLeaseEdge("w1", "sub-del", ""), "AddSubLeaseEdge")
	regAttempts(openSess)

	for _, tc := range []struct {
		name  string
		actor nex.Identity
		att   string
		extra error
	}{
		{"rival_w1", w1ID, "att-w2", nil},
		{"rival_w2", w2ID, "att-w1", nil},
		{"fork_cousin", w1ForkID, "att-w2", nex.ErrForkTaintViolation},
		{"sublease_delegator", subDelID, "att-w2", nil},
	} {
		err := drop(openSess.PruneSpeculativeLoser("stage_hedge", tc.actor, tc.att, tc.name, 10))
		wantTrue(t, errors.Is(err, nex.ErrProtocolV3SoD) && (tc.extra == nil || errors.Is(err, tc.extra)), "%s prune err = %v", tc.name, err)
	}
	wantTrue(t, errors.Is(drop(openSess.CommitSpeculativeWinner("stage_hedge", w1ID, "att-w1", "self-commit", 10)), nex.ErrProtocolV3SoD), "worker self-commit must fail")

	_, strictSess := setupSpeculativeTestSess(t, "proto-v3-speculative-strict", "hedge-strict-1", true, []v3TestActor{
		{name: "w1", fam: "google", conv: "st-w1", pub: w1Pub},
		{name: "w2", fam: "openai", conv: "st-w2", pub: w2Pub},
		{name: "non-dec", fam: "meta", conv: "st-nd", pub: nonDecPub},
		{name: "decider", fam: "deepseek", conv: "st-dec", pub: decPub, crd: true},
	}, w1Pub, w2Pub, decPub)
	regAttempts(strictSess)
	wantTrue(t, errors.Is(drop(strictSess.PruneSpeculativeLoser("stage_hedge", nonDecID, "att-w2", "unauthorized", 20)), nex.ErrSpeculativeAttempt), "non-decider prune must fail")

	var wins atomic.Int32
	var wg sync.WaitGroup
	attempts := []string{"att-w1", "att-w2"}
	for g := range 16 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if _, err := strictSess.CommitSpeculativeWinner("stage_hedge", decID, attempts[idx%2], "race", int64(30+idx)); err == nil {
				wins.Add(1)
			} else if !errors.Is(err, nex.ErrWinnerAlreadyCommitted) {
				t.Errorf("unexpected race error: %v", err)
			}
		}(g)
	}
	wg.Wait()
	wantEq(t, wins.Load(), int32(1), "speculative winner count")

	pruned, err := strictSess.PruneRemainingSpeculativeLosers("stage_hedge", decID, "superseded", 60)
	wantTrue(t, err == nil && len(pruned) == 1, "PruneRemainingSpeculativeLosers: len=%d err=%v", len(pruned), err)
	winnerID := strictSess.Transcript().Stages[0].Speculative.Winner.AttemptID
	wantTrue(t, errors.Is(drop(strictSess.PruneSpeculativeLoser("stage_hedge", decID, winnerID, "oops", 61)), nex.ErrWinnerAlreadyCommitted), "pruning winner must fail")
	noErr(t, strictSess.VerifyTranscript(), "VerifyTranscript")
}

func TestV3ProtocolV3_EndToEndSpeculativeReviewRemediationAndSoDReplay(t *testing.T) {
	ids, pubs := v3TestNewIdentities(t, 7)
	w1ID, w2ID, wit1ID, wit2ID, fresh1ID, fresh2ID, coordID := ids[0], ids[1], ids[2], ids[3], ids[4], ids[5], ids[6]
	w1Pub, w2Pub, wit1Pub, wit2Pub, fresh1Pub, fresh2Pub, coordPub := pubs[0], pubs[1], pubs[2], pubs[3], pubs[4], pubs[5], pubs[6]

	sodMgr := NewV3CausalSoDManager(nex.CausalSoDPolicy{
		RequireCrossFamilyRemediation: true,
		TrustedAuthorizers:            map[string]ed25519.PublicKey{coordPub.ID(): slices.Clone(coordPub.Signing)},
	})
	v3TestRegisterActors(t, sodMgr,
		v3TestActor{name: "w1", fam: "google", conv: "e2e-w1", pub: w1Pub},
		v3TestActor{name: "w2", fam: "openai", conv: "e2e-w2", pub: w2Pub},
		v3TestActor{name: "wit1", fam: "anthropic", conv: "e2e-wit1", pub: wit1Pub},
		v3TestActor{name: "wit2", fam: "meta", conv: "e2e-wit2", pub: wit2Pub},
		v3TestActor{name: "fresh1", fam: "openai", conv: "e2e-fresh1", pub: fresh1Pub},
		v3TestActor{name: "fresh2", fam: "deepseek", conv: "e2e-fresh2", pub: fresh2Pub},
		v3TestActor{name: "coordinator", fam: "google", conv: "e2e-coord", pub: coordPub, crd: true},
	)

	q2 := &nex.WitnessQuorum{RequiredM: 2, TotalN: 2, RequiredFamilies: 2, RequireStrictCrossFamily: true}
	spec := v3TestSpec("proto-v3-e2e-session", "e2e-run-1", "Speculative hedge -> graded review -> remediation -> terminal", sodMgr.Participants(), []nex.StageSpec{
		{ID: "stage_hedge", Kind: nex.StageKindSpeculative, Entry: true, MaxSpeculativeAttempts: 2, AllowedWorkers: []string{w1Pub.ID(), w2Pub.ID()}, AllowedDeciders: []string{coordPub.ID()}},
		{ID: "stage_review", Kind: nex.StageKindReview, AllowedWorkers: []string{w1Pub.ID()}, AllowedWitnesses: []string{wit1Pub.ID(), wit2Pub.ID()}, AllowedDeciders: []string{coordPub.ID()}, Quorum: q2},
		{ID: "stage_remediate", Kind: nex.StageKindWork, AllowedWorkers: []string{wit1Pub.ID()}, AllowedWitnesses: []string{fresh1Pub.ID(), fresh2Pub.ID()}, AllowedDeciders: []string{coordPub.ID()}, Quorum: q2},
		{ID: "stage_done", Kind: nex.StageKindTerminal, Terminal: true},
	}, []nex.TransitionRule{
		{From: "stage_hedge", To: "stage_review", Condition: nex.TransitionOnWinnerCommit},
		{From: "stage_review", To: "stage_remediate", Condition: nex.TransitionOnRejected},
		{From: "stage_remediate", To: "stage_done", Condition: nex.TransitionOnAccepted},
	}, nex.GradedReviewPolicy{MaxAllowedMajor: 1, BlockOnCritical: true, MinAverageScore: 0.85}, nil)

	sess, err := NewV3ProtocolSession(spec, sodMgr)
	noErr(t, err, "NewV3ProtocolSession")
	winDigest := nex.Hash("hedge-w1-patch")
	for _, r := range []struct {
		id           nex.Identity
		att, fam, dg string
	}{{w1ID, "att-w1", "google", winDigest}, {w2ID, "att-w2", "openai", nex.Hash("hedge-w2-patch")}} {
		noErr(t, drop(sess.RegisterSpeculativeAttempt("stage_hedge", r.id, r.att, r.fam)), "RegisterSpeculativeAttempt")
		noErr(t, drop(sess.SubmitSpeculativeReport("stage_hedge", r.id, r.att, r.dg, r.att)), "SubmitSpeculativeReport")
	}
	noErr(t, drop(sess.CommitSpeculativeWinner("stage_hedge", coordID, "att-w1", "best", 10)), "CommitSpeculativeWinner")
	noErr(t, drop(sess.PruneRemainingSpeculativeLosers("stage_hedge", coordID, "superseded", 11)), "PruneRemainingSpeculativeLosers")
	noErr(t, drop(sess.TransitionStage(coordID, "stage_hedge", "stage_review", nex.TransitionOnWinnerCommit, 12)), "TransitionStage(review)")

	noErr(t, drop(sess.SubmitStageReport(w1ID, "stage_review", winDigest, "patch v1", "google", 20)), "SubmitStageReport(review)")
	noErr(t, drop(sess.SubmitGradedReview(v3TestSignedGradedReview(t, spec, wit1ID, "stage_review", winDigest, "anthropic", nex.SeverityMajor, false, 0.2, "major defect"))), "SubmitGradedReview(wit1)")
	eval2, err := sess.SubmitGradedReview(v3TestSignedGradedReview(t, spec, wit2ID, "stage_review", winDigest, "meta", nex.SeverityCritical, false, 0.1, "critical defect"))
	wantTrue(t, err == nil && eval2.Status == nex.QuorumRejected, "SubmitGradedReview(wit2): eval=%+v err=%v", eval2, err)
	noErr(t, drop(sess.TransitionStage(coordID, "stage_review", "stage_remediate", nex.TransitionOnRejected, 25)), "TransitionStage(remediate)")

	remedDigest := nex.Hash("remediated-patch-v2")
	wantTrue(t, errors.Is(drop(sess.SubmitStageReport(wit1ID, "stage_remediate", remedDigest, "unilateral seize", "anthropic", 30)), nex.ErrDissentSeizeViolation), "unilateral SubmitStageReport must fail")

	remedStage := nex.StageArtifactEvent{StageID: "stage_remediate", Generation: 2, ParentStageIDs: []string{"stage_review"}}
	noErr(t, drop(sodMgr.AuthorizeCoordinatorRemediation("stage_review", &remedStage, coordID.Signing, "coordinator", "wit1")), "AuthorizeCoordinatorRemediation")
	noErr(t, drop(sess.SubmitStageReport(wit1ID, "stage_remediate", remedDigest, "fixed defect", "anthropic", 35)), "SubmitStageReport(remediate)")
	noErr(t, drop(sess.SubmitGradedReview(v3TestSignedGradedReview(t, spec, fresh1ID, "stage_remediate", remedDigest, "openai", nex.SeverityAdvisory, true, 0.95, "verified"))), "SubmitGradedReview(fresh1)")
	evalRem, err := sess.SubmitGradedReview(v3TestSignedGradedReview(t, spec, fresh2ID, "stage_remediate", remedDigest, "deepseek", nex.SeverityMinor, true, 0.91, "PASS"))
	wantTrue(t, err == nil && evalRem.Status == nex.QuorumAccepted, "SubmitGradedReview(fresh2): eval=%+v err=%v", evalRem, err)
	noErr(t, drop(sess.TransitionStage(coordID, "stage_remediate", "stage_done", nex.TransitionOnAccepted, 40)), "TransitionStage(done)")
	noErr(t, sess.VerifyTranscript(), "VerifyTranscript")
	noErr(t, sodMgr.VerifyProofBundle(), "VerifyProofBundle")
}
