package swarm

import (
	"crypto/ed25519"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestV3ProtocolV3_WitnessQuorumGradedReviewsAndChallengeDigest(t *testing.T) {
	wID, wPub := v3TestNewIdentity(t)
	wit1ID, wit1Pub := v3TestNewIdentity(t)
	wit2ID, wit2Pub := v3TestNewIdentity(t)
	wit3ID, wit3Pub := v3TestNewIdentity(t)
	decID, decPub := v3TestNewIdentity(t)
	_ = decID

	sodMgr := NewV3CausalSoDManager()
	for _, a := range []struct {
		name string
		pub  nex.Public
		fam  string
		conv string
		crd  bool
	}{
		{"worker", wPub, "google", "q-w", false},
		{"wit1", wit1Pub, "anthropic", "q-w1", false},
		{"wit2", wit2Pub, "openai", "q-w2", false},
		{"wit3", wit3Pub, "google", "q-w3", false},
		{"decider", decPub, "deepseek", "q-dec", true},
	} {
		if _, err := sodMgr.RegisterActorWithPublic(a.name, a.pub, a.fam, a.conv, "", a.conv, a.crd); err != nil {
			t.Fatal(err)
		}
	}

	// Severity normalization checks.
	for _, raw := range []string{"advisory", " MINOR ", "Major", "critical", "blocking"} {
		if _, err := NormalizeV3ReviewSeverity(raw); err != nil {
			t.Fatalf("NormalizeV3ReviewSeverity(%q): %v", raw, err)
		}
	}
	if _, err := NormalizeV3ReviewSeverity("bogus"); !errors.Is(err, nex.ErrProtocolV3Review) {
		t.Fatalf("unknown severity should fail with ErrProtocolV3Review")
	}

	policy := nex.GradedReviewPolicy{
		MaxAllowedMajor: 1,
		BlockOnCritical: true,
		MinAverageScore: 0.85,
	}
	quorum := nex.WitnessQuorum{
		RequiredM:                2,
		TotalN:                   3,
		RequiredFamilies:         2,
		RequireStrictCrossFamily: true,
	}
	spec, err := BuildV3SingleStageReviewSpec(
		"proto-v3-quorum-suite",
		"nonce-run-1",
		"Verify 2-of-3 cross-family graded review quorum & challenge digest",
		"review_stage",
		sodMgr.Participants(),
		[]string{wPub.ID()},
		[]string{wit1Pub.ID(), wit2Pub.ID(), wit3Pub.ID()},
		[]string{decPub.ID()},
		quorum,
		policy,
		sodMgr,
	)
	if err != nil {
		t.Fatalf("BuildV3SingleStageReviewSpec: %v", err)
	}
	digest := nex.Hash("deliverable-v3")

	// Reject SeverityBlocking with Approve=true and NaN/out-of-range scores.
	if _, err := SignV3GradedReview(spec, wit1ID, V3GradedReviewInput{
		StageID: "review_stage", TargetDigest: digest, ModelFamily: "anthropic",
		Severity: nex.SeverityBlocking, Approve: true, Score: 0.9, Assessment: "invalid",
	}); !errors.Is(err, nex.ErrProtocolV3Review) {
		t.Fatalf("blocking+approve err = %v, want ErrProtocolV3Review", err)
	}
	if _, err := SignV3GradedReview(spec, wit1ID, V3GradedReviewInput{
		StageID: "review_stage", TargetDigest: digest, ModelFamily: "anthropic",
		Severity: nex.SeverityAdvisory, Approve: true, Score: math.NaN(), Assessment: "nan",
	}); !errors.Is(err, nex.ErrProtocolV3Review) {
		t.Fatalf("NaN score err = %v, want ErrProtocolV3Review", err)
	}

	// Sign graded reviews across advisory, minor, major, critical.
	r1Minor := v3TestSignedGradedReview(t, spec, wit1ID, "review_stage", digest, "anthropic", nex.SeverityMinor, true, 0.92, "minor nit")
	r2Advisory := v3TestSignedGradedReview(t, spec, wit2ID, "review_stage", digest, "openai", nex.SeverityAdvisory, true, 0.94, "clean")

	// Early-settle M=2 across 2 distinct cross-worker families (avg 0.93 >= 0.85).
	eval, err := EvaluateV3StageQuorum(spec, "review_stage", []nex.GradedReview{r1Minor, r2Advisory}, "google")
	if err != nil {
		t.Fatalf("EvaluateV3StageQuorum early-settle: %v", err)
	}
	if eval.Status != nex.QuorumAccepted || eval.ApprovalCount != 2 || len(eval.DistinctFamilies) != 2 {
		t.Fatalf("expected early QuorumAccepted, got %+v", eval)
	}

	// MaxAllowedMajor=1: 2 Majors exceed limit -> QuorumRejected.
	r1Major := v3TestSignedGradedReview(t, spec, wit1ID, "review_stage", digest, "anthropic", nex.SeverityMajor, true, 0.88, "major 1")
	r2Major := v3TestSignedGradedReview(t, spec, wit2ID, "review_stage", digest, "openai", nex.SeverityMajor, true, 0.88, "major 2")
	evalMaj, err := EvaluateV3StageQuorum(spec, "review_stage", []nex.GradedReview{r1Major, r2Major}, "google")
	if err != nil || evalMaj.Status != nex.QuorumRejected || evalMaj.Reason != "major_severity_limit_exceeded" {
		t.Fatalf("expected major_severity_limit_exceeded, got %+v err=%v", evalMaj, err)
	}

	// BlockOnCritical=true treats SeverityCritical as blocking failure even when Approve=true!
	r1Crit := v3TestSignedGradedReview(t, spec, wit1ID, "review_stage", digest, "anthropic", nex.SeverityCritical, true, 0.90, "crit 1")
	r2Crit := v3TestSignedGradedReview(t, spec, wit2ID, "review_stage", digest, "openai", nex.SeverityCritical, true, 0.90, "crit 2")
	isBlk, err := V3StageReviewIsBlocking(spec, "review_stage", r1Crit)
	if err != nil || !isBlk {
		t.Fatalf("expected SeverityCritical blocking under BlockOnCritical=true, got %v err=%v", isBlk, err)
	}
	evalCrit, err := EvaluateV3StageQuorum(spec, "review_stage", []nex.GradedReview{r1Crit, r2Crit}, "google")
	if err != nil || evalCrit.Status != nex.QuorumRejected || evalCrit.BlockingCount != 2 {
		t.Fatalf("expected critical reviews to trigger QuorumRejected, got %+v err=%v", evalCrit, err)
	}

	// RequireStrictCrossFamily rejects a witness matching worker's ModelFamily ("google").
	r3SameAsWorker := v3TestSignedGradedReview(t, spec, wit3ID, "review_stage", digest, "google", nex.SeverityAdvisory, true, 0.99, "same family as worker")
	evalStrict, err := EvaluateV3StageQuorum(spec, "review_stage", []nex.GradedReview{r1Minor, r3SameAsWorker}, "google")
	if err != nil || evalStrict.Status != nex.QuorumPending || evalStrict.BlockingCount != 1 {
		t.Fatalf("expected worker-family witness blocked under strict cross-family, got %+v err=%v", evalStrict, err)
	}

	// Cross-run ChallengeDigest replay (same ProtocolID, different Nonce) MUST fail closed!
	specRun2 := spec
	specRun2.Nonce = "nonce-run-2"
	if _, err := EvaluateV3StageQuorum(specRun2, "review_stage", []nex.GradedReview{r1Minor, r2Advisory}, "google"); !errors.Is(err, nex.ErrProtocolV3Review) {
		t.Fatalf("cross-Nonce ChallengeDigest replay err = %v, want ErrProtocolV3Review", err)
	}

	// Blank / empty TargetDigest MUST fail closed!
	blankTarget := r1Minor
	blankTarget.TargetDigest = ""
	if _, err := EvaluateV3StageQuorum(spec, "review_stage", []nex.GradedReview{blankTarget}, "google"); !errors.Is(err, nex.ErrProtocolV3Review) {
		t.Fatalf("empty TargetDigest err = %v, want ErrProtocolV3Review", err)
	}

	// Full session + VerifyTranscriptAndProof checks.
	sess, err := NewV3ProtocolSession(spec, sodMgr)
	if err != nil {
		t.Fatalf("NewV3ProtocolSession: %v", err)
	}
	if _, err := sess.SubmitStageReport(wID, "review_stage", digest, "deliverable submitted", "google", 100); err != nil {
		t.Fatalf("SubmitStageReport: %v", err)
	}
	if _, err := sess.SubmitGradedReview(r1Minor); err != nil {
		t.Fatalf("SubmitGradedReview(r1Minor): %v", err)
	}
	if eval2, err := sess.SubmitGradedReview(r2Advisory); err != nil || eval2.Status != nex.QuorumAccepted {
		t.Fatalf("SubmitGradedReview(r2Advisory): eval=%+v err=%v", eval2, err)
	}
	if err := sess.VerifyTranscript(); err != nil {
		t.Fatalf("sess.VerifyTranscript: %v", err)
	}
}

func TestV3ProtocolV3_SpeculativeHedgingWorkerPruneDenialAndWinnerRace(t *testing.T) {
	w1ID, w1Pub := v3TestNewIdentity(t)
	w2ID, w2Pub := v3TestNewIdentity(t)
	w1ForkID, w1ForkPub := v3TestNewIdentity(t)
	subDelID, subDelPub := v3TestNewIdentity(t)
	_ = subDelID
	nonDecID, nonDecPub := v3TestNewIdentity(t)
	decID, decPub := v3TestNewIdentity(t)

	sodMgr := NewV3CausalSoDManager()
	for _, a := range []struct {
		name string
		pub  nex.Public
		fam  string
		conv string
		src  string
		root string
		crd  bool
	}{
		{"w1", w1Pub, "google", "sp-w1", "", "sp-w1", false},
		{"w2", w2Pub, "openai", "sp-w2", "", "sp-w2", false},
		{"w1-fork", w1ForkPub, "anthropic", "sp-w1-fork", "sp-w1", "sp-w1", false},
		{"sub-del", subDelPub, "meta", "sp-subdel", "", "sp-subdel", false},
		{"non-dec", nonDecPub, "meta", "sp-nondec", "", "sp-nondec", false},
		{"decider", decPub, "deepseek", "sp-dec", "", "sp-dec", true},
	} {
		if _, err := sodMgr.RegisterActorWithPublic(a.name, a.pub, a.fam, a.conv, a.src, a.root, a.crd); err != nil {
			t.Fatal(err)
		}
	}
	if err := sodMgr.AddSubLeaseEdge("w1", "sub-del", ""); err != nil {
		t.Fatal(err)
	}

	// Open AllowedDeciders spec to prove Blueprint §7.5 & SpeculativeAttemptSet
	// forbid workers, rival hedgers, fork-tainted cousins, and SubLease delegators
	// from pruning even without an explicit AllowedDeciders allowlist!
	openSpec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   "proto-v3-speculative-open",
		Nonce:        "hedge-open-1",
		Participants: sodMgr.Participants(),
		Stages: []nex.StageSpec{
			{
				ID:                     "stage_hedge",
				Kind:                   nex.StageKindSpeculative,
				Entry:                  true,
				Terminal:               true,
				MaxSpeculativeAttempts: 3,
				AllowedWorkers:         []string{w1Pub.ID(), w2Pub.ID()},
			},
		},
	}
	openSess, err := NewV3ProtocolSession(openSpec, sodMgr)
	if err != nil {
		t.Fatalf("NewV3ProtocolSession(openSpec): %v", err)
	}
	if _, err := openSess.RegisterSpeculativeAttempt("stage_hedge", w1ID, "att-w1", "google"); err != nil {
		t.Fatalf("RegisterSpeculativeAttempt(w1): %v", err)
	}
	if _, err := openSess.RegisterSpeculativeAttempt("stage_hedge", w2ID, "att-w2", "openai"); err != nil {
		t.Fatalf("RegisterSpeculativeAttempt(w2): %v", err)
	}
	if _, err := openSess.SubmitSpeculativeReport("stage_hedge", w1ID, "att-w1", nex.Hash("sol-w1"), "w1 solution"); err != nil {
		t.Fatal(err)
	}
	if _, err := openSess.SubmitSpeculativeReport("stage_hedge", w2ID, "att-w2", nex.Hash("sol-w2"), "w2 solution"); err != nil {
		t.Fatal(err)
	}

	// Adversarial worker prune denial checks:
	// 1. Worker w1 trying to prune rival att-w2 -> ErrProtocolV3SoD!
	if _, err := openSess.PruneSpeculativeLoser("stage_hedge", w1ID, "att-w2", "rival sabotage", 10); !errors.Is(err, nex.ErrProtocolV3SoD) {
		t.Fatalf("rival worker w1 pruning att-w2 err = %v, want ErrProtocolV3SoD", err)
	}
	// 2. Worker w2 trying to prune own att-w2 or rival att-w1 -> ErrProtocolV3SoD!
	if _, err := openSess.PruneSpeculativeLoser("stage_hedge", w2ID, "att-w1", "rival sabotage 2", 10); !errors.Is(err, nex.ErrProtocolV3SoD) {
		t.Fatalf("rival worker w2 pruning att-w1 err = %v, want ErrProtocolV3SoD", err)
	}
	// 3. Fork-tainted cousin of w1 trying to prune att-w2 -> ErrProtocolV3SoD + ErrForkTaintViolation!
	if _, err := openSess.PruneSpeculativeLoser("stage_hedge", w1ForkID, "att-w2", "fork cousin prune", 10); !errors.Is(err, nex.ErrProtocolV3SoD) || !errors.Is(err, nex.ErrForkTaintViolation) {
		t.Fatalf("fork-tainted cousin prune err = %v, want ErrProtocolV3SoD+ErrForkTaintViolation", err)
	}
	// 4. SubLease delegator of w1 trying to prune att-w2 -> ErrProtocolV3SoD!
	if _, err := openSess.PruneSpeculativeLoser("stage_hedge", subDelID, "att-w2", "delegator prune", 10); !errors.Is(err, nex.ErrProtocolV3SoD) {
		t.Fatalf("SubLease delegator prune err = %v, want ErrProtocolV3SoD", err)
	}
	// 5. Worker trying to self-commit winner -> ErrProtocolV3SoD!
	if _, err := openSess.CommitSpeculativeWinner("stage_hedge", w1ID, "att-w1", "self-commit", 10); !errors.Is(err, nex.ErrProtocolV3SoD) {
		t.Fatalf("worker self-commit err = %v, want ErrProtocolV3SoD", err)
	}

	// Strict AllowedDeciders spec: non-decider participant also rejected!
	strictMgr := NewV3CausalSoDManager()
	for _, a := range []struct {
		name string
		pub  nex.Public
		fam  string
		conv string
		crd  bool
	}{
		{"w1", w1Pub, "google", "st-w1", false},
		{"w2", w2Pub, "openai", "st-w2", false},
		{"non-dec", nonDecPub, "meta", "st-nd", false},
		{"decider", decPub, "deepseek", "st-dec", true},
	} {
		if _, err := strictMgr.RegisterActorWithPublic(a.name, a.pub, a.fam, a.conv, "", a.conv, a.crd); err != nil {
			t.Fatal(err)
		}
	}
	strictSpec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   "proto-v3-speculative-strict",
		Nonce:        "hedge-strict-1",
		Participants: strictMgr.Participants(),
		Stages: []nex.StageSpec{
			{
				ID:                     "stage_hedge",
				Kind:                   nex.StageKindSpeculative,
				Entry:                  true,
				Terminal:               true,
				MaxSpeculativeAttempts: 3,
				AllowedWorkers:         []string{w1Pub.ID(), w2Pub.ID()},
				AllowedDeciders:        []string{decPub.ID()},
			},
		},
	}
	strictSess, err := NewV3ProtocolSession(strictSpec, strictMgr)
	if err != nil {
		t.Fatalf("NewV3ProtocolSession(strictSpec): %v", err)
	}
	if _, err := strictSess.RegisterSpeculativeAttempt("stage_hedge", w1ID, "att-w1", "google"); err != nil {
		t.Fatal(err)
	}
	if _, err := strictSess.RegisterSpeculativeAttempt("stage_hedge", w2ID, "att-w2", "openai"); err != nil {
		t.Fatal(err)
	}
	if _, err := strictSess.SubmitSpeculativeReport("stage_hedge", w1ID, "att-w1", nex.Hash("sol-w1"), "w1"); err != nil {
		t.Fatal(err)
	}
	if _, err := strictSess.SubmitSpeculativeReport("stage_hedge", w2ID, "att-w2", nex.Hash("sol-w2"), "w2"); err != nil {
		t.Fatal(err)
	}
	if _, err := strictSess.PruneSpeculativeLoser("stage_hedge", nonDecID, "att-w2", "unauthorized", 20); !errors.Is(err, nex.ErrSpeculativeAttempt) {
		t.Fatalf("non-decider prune err = %v, want ErrSpeculativeAttempt", err)
	}

	// Concurrent -race winner race: 16 goroutines racing CommitSpeculativeWinner -> strictly 1 winner!
	var wins atomic.Int32
	var wg sync.WaitGroup
	attempts := []string{"att-w1", "att-w2"}
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			att := attempts[idx%len(attempts)]
			_, err := strictSess.CommitSpeculativeWinner("stage_hedge", decID, att, "race commit", int64(30+idx))
			if err == nil {
				wins.Add(1)
			} else if !errors.Is(err, nex.ErrWinnerAlreadyCommitted) {
				t.Errorf("unexpected race error: %v", err)
			}
		}(g)
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("expected exactly 1 speculative winner, got %d", wins.Load())
	}

	// Prune remaining loser cleanly via decider; cannot prune committed winner!
	prunedReceipts, err := strictSess.PruneRemainingSpeculativeLosers("stage_hedge", decID, "superseded by winner", 60)
	if err != nil || len(prunedReceipts) != 1 {
		t.Fatalf("PruneRemainingSpeculativeLosers: len=%d err=%v", len(prunedReceipts), err)
	}
	winnerAttempt := strictSess.Transcript().Stages[0].Speculative.Winner.AttemptID
	if _, err := strictSess.PruneSpeculativeLoser("stage_hedge", decID, winnerAttempt, "oops", 61); !errors.Is(err, nex.ErrWinnerAlreadyCommitted) {
		t.Fatalf("pruning committed winner err = %v, want ErrWinnerAlreadyCommitted", err)
	}
	if err := strictSess.VerifyTranscript(); err != nil {
		t.Fatalf("strictSess.VerifyTranscript: %v", err)
	}
}

func TestV3ProtocolV3_EndToEndSpeculativeReviewRemediationAndSoDReplay(t *testing.T) {
	w1ID, w1Pub := v3TestNewIdentity(t)
	w2ID, w2Pub := v3TestNewIdentity(t)
	wit1ID, wit1Pub := v3TestNewIdentity(t)
	wit2ID, wit2Pub := v3TestNewIdentity(t)
	fresh1ID, fresh1Pub := v3TestNewIdentity(t)
	fresh2ID, fresh2Pub := v3TestNewIdentity(t)
	coordID, coordPub := v3TestNewIdentity(t)

	pol := nex.CausalSoDPolicy{
		RequireCrossFamilyRemediation: true,
		TrustedAuthorizers: map[string]ed25519.PublicKey{
			coordPub.ID(): append(ed25519.PublicKey(nil), coordPub.Signing...),
		},
	}
	sodMgr := NewV3CausalSoDManager(pol)
	for _, a := range []struct {
		name string
		pub  nex.Public
		fam  string
		conv string
		crd  bool
	}{
		{"w1", w1Pub, "google", "e2e-w1", false},
		{"w2", w2Pub, "openai", "e2e-w2", false},
		{"wit1", wit1Pub, "anthropic", "e2e-wit1", false},
		{"wit2", wit2Pub, "meta", "e2e-wit2", false},
		{"fresh1", fresh1Pub, "openai", "e2e-fresh1", false},
		{"fresh2", fresh2Pub, "deepseek", "e2e-fresh2", false},
		{"coordinator", coordPub, "google", "e2e-coord", true},
	} {
		if _, err := sodMgr.RegisterActorWithPublic(a.name, a.pub, a.fam, a.conv, "", a.conv, a.crd); err != nil {
			t.Fatal(err)
		}
	}

	spec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   "proto-v3-e2e-session",
		Nonce:        "e2e-run-1",
		Purpose:      "Speculative hedge -> graded review rejection -> authorized remediation -> terminal",
		Participants: sodMgr.Participants(),
		Stages: []nex.StageSpec{
			{
				ID:                     "stage_hedge",
				Kind:                   nex.StageKindSpeculative,
				Entry:                  true,
				MaxSpeculativeAttempts: 2,
				AllowedWorkers:         []string{w1Pub.ID(), w2Pub.ID()},
				AllowedDeciders:        []string{coordPub.ID()},
			},
			{
				ID:               "stage_review",
				Kind:             nex.StageKindReview,
				AllowedWorkers:   []string{w1Pub.ID()},
				AllowedWitnesses: []string{wit1Pub.ID(), wit2Pub.ID()},
				AllowedDeciders:  []string{coordPub.ID()},
				Quorum:           &nex.WitnessQuorum{RequiredM: 2, TotalN: 2, RequiredFamilies: 2, RequireStrictCrossFamily: true},
			},
			{
				ID:               "stage_remediate",
				Kind:             nex.StageKindWork,
				AllowedWorkers:   []string{wit1Pub.ID()},
				AllowedWitnesses: []string{fresh1Pub.ID(), fresh2Pub.ID()},
				AllowedDeciders:  []string{coordPub.ID()},
				Quorum:           &nex.WitnessQuorum{RequiredM: 2, TotalN: 2, RequiredFamilies: 2, RequireStrictCrossFamily: true},
			},
			{
				ID:       "stage_done",
				Kind:     nex.StageKindTerminal,
				Terminal: true,
			},
		},
		Transitions: []nex.TransitionRule{
			{From: "stage_hedge", To: "stage_review", Condition: nex.TransitionOnWinnerCommit},
			{From: "stage_review", To: "stage_remediate", Condition: nex.TransitionOnRejected},
			{From: "stage_remediate", To: "stage_done", Condition: nex.TransitionOnAccepted},
		},
		ReviewPolicy: nex.GradedReviewPolicy{
			MaxAllowedMajor: 1,
			BlockOnCritical: true,
			MinAverageScore: 0.85,
		},
	}

	sess, err := NewV3ProtocolSession(spec, sodMgr)
	if err != nil {
		t.Fatalf("NewV3ProtocolSession: %v", err)
	}

	// Stage 1: speculative hedge -> commit w1, prune w2 -> transition to review.
	winDigest := nex.Hash("hedge-w1-patch")
	if _, err := sess.RegisterSpeculativeAttempt("stage_hedge", w1ID, "att-w1", "google"); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.RegisterSpeculativeAttempt("stage_hedge", w2ID, "att-w2", "openai"); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.SubmitSpeculativeReport("stage_hedge", w1ID, "att-w1", winDigest, "patch v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.SubmitSpeculativeReport("stage_hedge", w2ID, "att-w2", nex.Hash("hedge-w2-patch"), "patch v2"); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.CommitSpeculativeWinner("stage_hedge", coordID, "att-w1", "best solution", 10); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.PruneRemainingSpeculativeLosers("stage_hedge", coordID, "superseded", 11); err != nil {
		t.Fatal(err)
	}
	if _, err := sess.TransitionStage(coordID, "stage_hedge", "stage_review", nex.TransitionOnWinnerCommit, 12); err != nil {
		t.Fatalf("TransitionStage(hedge->review): %v", err)
	}

	// Stage 2: review rejection with {Approve: false, Severity: SeverityMajor} -> transition to remediate.
	if _, err := sess.SubmitStageReport(w1ID, "stage_review", winDigest, "patch v1 for review", "google", 20); err != nil {
		t.Fatal(err)
	}
	rev1 := v3TestSignedGradedReview(t, spec, wit1ID, "stage_review", winDigest, "anthropic", nex.SeverityMajor, false, 0.2, "major defect blocks merge")
	rev2 := v3TestSignedGradedReview(t, spec, wit2ID, "stage_review", winDigest, "meta", nex.SeverityCritical, false, 0.1, "confirmed critical defect")
	if _, err := sess.SubmitGradedReview(rev1); err != nil {
		t.Fatalf("SubmitGradedReview(rev1): %v", err)
	}
	if eval2, err := sess.SubmitGradedReview(rev2); err != nil || eval2.Status != nex.QuorumRejected {
		t.Fatalf("SubmitGradedReview(rev2): eval=%+v err=%v", eval2, err)
	}
	if _, err := sess.TransitionStage(coordID, "stage_review", "stage_remediate", nex.TransitionOnRejected, 25); err != nil {
		t.Fatalf("TransitionStage(review->remediate): %v", err)
	}

	// Unilateral remediation seizure by wit1 before RemediationAuthorization MUST fail closed!
	remedDigest := nex.Hash("remediated-patch-v2")
	if _, err := sess.SubmitStageReport(wit1ID, "stage_remediate", remedDigest, "unilateral seize", "anthropic", 30); !errors.Is(err, nex.ErrDissentSeizeViolation) {
		t.Fatalf("unilateral SubmitStageReport(stage_remediate) err = %v, want ErrDissentSeizeViolation", err)
	}

	// Authorize remediation via coordinator -> wit1 submits report -> fresh cross-family witnesses approve -> terminal!
	remedStage := nex.StageArtifactEvent{StageID: "stage_remediate", Generation: 2, ParentStageIDs: []string{"stage_review"}}
	auth, err := sodMgr.AuthorizeCoordinatorRemediation("stage_review", &remedStage, coordID.Signing, "coordinator", "wit1")
	if err != nil {
		t.Fatalf("AuthorizeCoordinatorRemediation: %v", err)
	}
	_ = auth

	if _, err := sess.SubmitStageReport(wit1ID, "stage_remediate", remedDigest, "fixed blocking defect", "anthropic", 35); err != nil {
		t.Fatalf("authorized SubmitStageReport(stage_remediate): %v", err)
	}
	freshRev1 := v3TestSignedGradedReview(t, spec, fresh1ID, "stage_remediate", remedDigest, "openai", nex.SeverityAdvisory, true, 0.95, "verified fix")
	freshRev2 := v3TestSignedGradedReview(t, spec, fresh2ID, "stage_remediate", remedDigest, "deepseek", nex.SeverityMinor, true, 0.91, "cross-family PASS")
	if _, err := sess.SubmitGradedReview(freshRev1); err != nil {
		t.Fatalf("SubmitGradedReview(freshRev1): %v", err)
	}
	if evalRem, err := sess.SubmitGradedReview(freshRev2); err != nil || evalRem.Status != nex.QuorumAccepted {
		t.Fatalf("SubmitGradedReview(freshRev2): eval=%+v err=%v", evalRem, err)
	}
	if _, err := sess.TransitionStage(coordID, "stage_remediate", "stage_done", nex.TransitionOnAccepted, 40); err != nil {
		t.Fatalf("TransitionStage(remediate->done): %v", err)
	}

	// Verify full transcript & proof bundle offline!
	if err := sess.VerifyTranscript(); err != nil {
		t.Fatalf("sess.VerifyTranscript: %v", err)
	}
	if err := sodMgr.VerifyProofBundle(); err != nil {
		t.Fatalf("sodMgr.VerifyProofBundle: %v", err)
	}
}
