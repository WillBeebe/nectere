package commitment

import (
	"errors"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

func reviewCommitFixture(t *testing.T) (ReviewAdapter, lifecycle.ReviewCommit, string, *[]string) {
	t.Helper()
	claims, claim, _, trace := claimFixture(t)
	claimed, err := claims.CommitClaim(claim)
	if err != nil {
		t.Fatal(err)
	}
	reports := ReportAdapter{Stores: claims.Stores, Artifacts: &reportTestArtifacts{}, Signer: claims.Signers["worker"]}
	artifacts, err := reports.StoreArtifacts(lifecycle.ReportArtifactCommand{Content: "completed", MediaType: "text/markdown"})
	if err != nil {
		t.Fatal(err)
	}
	reported, err := commitPreparedReportForTest(reports, lifecycle.ReportCommit{TaskName: "task", ProtocolID: claimed.Lease.ProtocolID, Scope: "scope", Slot: "report", Purpose: "work", Expected: lifecycle.TaskVersion{Generation: 1}, Height: 3, Worker: claim.Worker, Outcome: nex.WorkCompleted, Artifacts: artifacts})
	if err != nil {
		t.Fatal(err)
	}
	*trace = nil
	return ReviewAdapter{Protocols: claims.Stores.Protocols, Witness: claims.Signers["witness"]}, lifecycle.ReviewCommit{TaskName: "task", Caller: "witness", ProtocolID: claimed.Lease.ProtocolID, ActorID: claim.Witnesses[0].PublicID, Scope: "scope", ReportHash: reported.Report.Digest, AssessmentHash: nex.Hash("checked"), Generation: 1, Height: 4, Attestation: &nex.ExecutionAttestation{ProviderFamily: "anthropic", MetadataHash: nex.Hash("server-metadata")}}, reported.ProtocolHead, trace
}

func TestReviewCommitPreservesSignedTranscriptAndReceipt(t *testing.T) {
	adapter, req, priorHead, trace := reviewCommitFixture(t)
	requestHash := nex.Hash(req)
	receipt, err := adapter.CommitReview(req)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.ProtocolID != req.ProtocolID || receipt.ReportHash != req.ReportHash || receipt.Generation != 1 || receipt.Height != 4 || receipt.Dissent != req.Dissent || receipt.CommitHash != requestHash || receipt.Head == priorHead {
		t.Fatalf("unbound receipt: %+v", receipt)
	}
	rawSpec, rawTranscript, _, _, err := adapter.Protocols.ExportSignedBytes(req.ProtocolID)
	if err != nil {
		t.Fatal(err)
	}
	spec, _ := nex.DecodeProtocolSpecV3Strict(rawSpec)
	exec, _ := nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
	if err = nex.VerifyProtocolV3Transcript(spec, exec); err != nil {
		t.Fatal(err)
	}
	if len(exec.Stages) != 1 || len(exec.Stages[0].Reviews) != 1 {
		t.Fatalf("unexpected review count in stage: %+v", exec.Stages)
	}
	rev := exec.Stages[0].Reviews[0]
	if rev.ReviewerID != req.ActorID || rev.TargetDigest != req.ReportHash || rev.AssessmentDigest != req.AssessmentHash || !rev.Approve || rev.ModelFamily != "anthropic" {
		t.Fatalf("signed V3 graded review mismatch: %+v", rev)
	}
	if !reflect.DeepEqual(*trace, []string{"witness:graded_review"}) || nex.Hash(req) != requestHash {
		t.Fatalf("signing changed request/order: %v", *trace)
	}
	// A duplicate must never append a second review for the same reviewer.
	if _, err := adapter.CommitReview(req); err != nil {
		t.Fatalf("idempotent duplicate review failed: %v", err)
	}
	_, afterTranscript, _, _, err := adapter.Protocols.ExportSignedBytes(req.ProtocolID)
	if err != nil {
		t.Fatal(err)
	}
	afterExec, _ := nex.DecodeProtocolV3TranscriptStrict(afterTranscript)
	if len(afterExec.Stages[0].Reviews) != 1 {
		t.Fatalf("duplicate review appended: reviews=%d", len(afterExec.Stages[0].Reviews))
	}
}

func TestReviewCommitFailureDoesNotReturnUsableReceipt(t *testing.T) {
	adapter, req, _, _ := reviewCommitFixture(t)
	sentinel := errors.New("witness key unavailable")
	adapter.Witness = reportErrorSigner{sentinel}
	receipt, err := adapter.CommitReview(req)
	if !errors.Is(err, sentinel) || receipt != (lifecycle.ReviewReceipt{}) {
		t.Fatalf("signer failure returned receipt: %+v %v", receipt, err)
	}
	_, rawTranscript, _, _, err := adapter.Protocols.ExportSignedBytes(req.ProtocolID)
	if err != nil {
		t.Fatal(err)
	}
	exec, _ := nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
	if len(exec.Stages) != 1 || len(exec.Stages[0].Reviews) != 0 {
		t.Fatalf("failed signer appended review: %+v", exec.Stages)
	}
	if _, err = (ReviewAdapter{}).CommitReview(req); err == nil {
		t.Fatal("missing capabilities accepted")
	}
}

func TestReviewCommitRecomputesPendingQuorumStatus(t *testing.T) {
	adapter, req, _, _ := reviewCommitFixture(t)
	rawSpec, rawTranscript, _, rawSoD, err := adapter.Protocols.ExportSignedBytes(req.ProtocolID)
	if err != nil {
		t.Fatal(err)
	}
	_ = rawSpec
	exec, err := nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
	if err != nil {
		t.Fatal(err)
	}
	var sodProof *nex.CausalSoDProofBundle
	if len(rawSoD) > 0 {
		var dec nex.CausalSoDProofBundle
		if err := nex.DecodeStrictJSON(rawSoD, nex.MaxWireBundleBytes, &dec); err == nil {
			sodProof = &dec
		}
	}
	exec.Stages[0].Status = nex.QuorumPending
	if _, err := adapter.Protocols.RecordTranscript(req.ProtocolID, exec, sodProof, nex.TrustedSoDContextV3{}); err != nil {
		t.Fatalf("seed pending transcript: %v", err)
	}

	if _, err := adapter.CommitReview(req); err != nil {
		t.Fatalf("CommitReview after witness rollover/pending stage failed: %v", err)
	}
	_, afterTranscript, _, _, err := adapter.Protocols.ExportSignedBytes(req.ProtocolID)
	if err != nil {
		t.Fatal(err)
	}
	afterExec, err := nex.DecodeProtocolV3TranscriptStrict(afterTranscript)
	if err != nil {
		t.Fatal(err)
	}
	if afterExec.Stages[0].Status != nex.QuorumAccepted {
		t.Fatalf("stage quorum status = %q, want %q", afterExec.Stages[0].Status, nex.QuorumAccepted)
	}
}

func reviewTestSignGraded(t *testing.T, id nex.Identity, spec nex.ProtocolSpecV3, stageID, targetDigest, family string, approve bool, sev nex.ReviewSeverity, score float64) nex.GradedReview {
	t.Helper()
	pub, err := id.Public()
	if err != nil {
		t.Fatal(err)
	}
	ch, err := nex.ComputeReviewChallengeDigest(spec, stageID, targetDigest)
	if err != nil {
		t.Fatal(err)
	}
	rev, err := nex.SignGradedReview(id, nex.GradedReview{
		ProtocolID:       spec.ProtocolID,
		StageID:          stageID,
		TargetDigest:     targetDigest,
		ReviewerID:       pub.ID(),
		ModelFamily:      family,
		Severity:         sev,
		Approve:          approve,
		Score:            score,
		Assessment:       "assessed",
		AssessmentDigest: nex.Hash("assessed-" + pub.ID()),
		ChallengeDigest:  ch,
	})
	if err != nil {
		t.Fatal(err)
	}
	return rev
}

func TestEvaluateStageStatus_PoliciesQuorumsFamilyAndInvalidInputs(t *testing.T) {
	coord, _ := nex.NewIdentity()
	worker, _ := nex.NewIdentity()
	w1, _ := nex.NewIdentity()
	w2, _ := nex.NewIdentity()
	cp, _ := coord.Public()
	wp, _ := worker.Public()
	p1, _ := w1.Public()
	p2, _ := w2.Public()

	protoID := nex.Hash("eval-stage-status")
	targetDigest := nex.Hash("target-report")
	spec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   protoID,
		Nonce:        "eval-stage",
		Purpose:      "verify EvaluateStageStatus",
		Participants: []nex.Public{cp, wp, p1, p2},
		ReviewPolicy: nex.GradedReviewPolicy{BlockOnCritical: true, MinAverageScore: 0.5},
		Stages: []nex.StageSpec{{
			ID:               "work",
			Name:             "work",
			Kind:             nex.StageKindWork,
			Entry:            true,
			Terminal:         true,
			Quorum:           &nex.WitnessQuorum{RequiredM: 2, TotalN: 2, RequireStrictCrossFamily: true},
			ReviewPolicy:     &nex.GradedReviewPolicy{BlockOnCritical: false, MinAverageScore: 0.5},
			AllowedWorkers:   []string{wp.ID()},
			AllowedWitnesses: []string{p1.ID(), p2.ID()},
			AllowedDeciders:  []string{cp.ID()},
		}},
	}
	report := &nex.StageReport{
		ProtocolID:  protoID,
		StageID:     "work",
		WorkerID:    wp.ID(),
		ModelFamily: "google",
		Digest:      targetDigest,
	}

	// Pre-review (0 reviews): preserves "" even when stSpec.Quorum is non-nil.
	if st, err := EvaluateStageStatus(spec, nex.StageExecution{StageID: "work", Report: report}); err != nil || st != "" {
		t.Fatalf("pre-review EvaluateStageStatus = (%q, %v), want (\"\", nil)", st, err)
	}

	// Progressive pending -> accepted (with StageSpec.ReviewPolicy BlockOnCritical:false override).
	r1CriticalApprove := reviewTestSignGraded(t, w1, spec, "work", targetDigest, "anthropic", true, nex.SeverityCritical, 0.9)
	if st, err := EvaluateStageStatus(spec, nex.StageExecution{
		StageID: "work", Report: report, Reviews: []nex.GradedReview{r1CriticalApprove},
	}); err != nil || st != nex.QuorumPending {
		t.Fatalf("1/2 review status = (%q, %v), want pending", st, err)
	}
	r2DistinctApprove := reviewTestSignGraded(t, w2, spec, "work", targetDigest, "openai", true, nex.SeverityAdvisory, 0.9)
	if st, err := EvaluateStageStatus(spec, nex.StageExecution{
		StageID: "work", Report: report, Reviews: []nex.GradedReview{r1CriticalApprove, r2DistinctApprove},
	}); err != nil || st != nex.QuorumAccepted {
		t.Fatalf("2/2 approve status = (%q, %v), want accepted", st, err)
	}

	// Worker model-family collusion check via Report.ModelFamily (same family "google" blocks).
	r2SameFamily := reviewTestSignGraded(t, w2, spec, "work", targetDigest, "google", true, nex.SeverityAdvisory, 0.9)
	if st, err := EvaluateStageStatus(spec, nex.StageExecution{
		StageID: "work", Report: report, Reviews: []nex.GradedReview{r1CriticalApprove, r2SameFamily},
	}); err != nil || st != nex.QuorumRejected {
		t.Fatalf("same-family 2/2 status = (%q, %v), want rejected", st, err)
	}

	// Speculative winner model-family binding when Report is nil.
	specSnap := &nex.SpeculativeAttemptSnapshot{
		Attempts: []nex.SpeculativeAttempt{{AttemptID: "a1", WorkerID: wp.ID(), ModelFamily: "google"}},
		Winner:   &nex.SpeculativeWinnerCommitment{AttemptID: "a1", WorkerID: wp.ID(), ReportDigest: targetDigest},
	}
	if st, err := EvaluateStageStatus(spec, nex.StageExecution{
		StageID: "work", Speculative: specSnap, Reviews: []nex.GradedReview{r1CriticalApprove, r2SameFamily},
	}); err != nil || st != nex.QuorumRejected {
		t.Fatalf("speculative winner same-family status = (%q, %v), want rejected", st, err)
	}

	// Majority-like quorum (RequiredM=1, TotalN=2): dissent -> pending, then approve -> accepted.
	specFlex := spec
	specFlex.Stages = []nex.StageSpec{spec.Stages[0]}
	specFlex.Stages[0].Quorum = &nex.WitnessQuorum{RequiredM: 1, TotalN: 2}
	r1Dissent := reviewTestSignGraded(t, w1, specFlex, "work", targetDigest, "anthropic", false, nex.SeverityBlocking, 0.0)
	if st, err := EvaluateStageStatus(specFlex, nex.StageExecution{
		StageID: "work", Report: report, Reviews: []nex.GradedReview{r1Dissent},
	}); err != nil || st != nex.QuorumPending {
		t.Fatalf("1/2 dissent under M=1,N=2 status = (%q, %v), want pending", st, err)
	}

	// Invalid inputs fail closed.
	for _, tc := range []struct {
		name  string
		spec  nex.ProtocolSpecV3
		stage nex.StageExecution
	}{
		{"no_stages", nex.ProtocolSpecV3{ProtocolID: protoID}, nex.StageExecution{StageID: "work"}},
		{"empty_stage_id", spec, nex.StageExecution{}},
		{"unknown_stage", spec, nex.StageExecution{StageID: "missing"}},
		{"too_many_reviews", spec, nex.StageExecution{StageID: "work", Reviews: []nex.GradedReview{r1CriticalApprove, r2DistinctApprove, r1Dissent}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := EvaluateStageStatus(tc.spec, tc.stage); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestReviewCommitProgressivePendingAcceptedAndRejectedStatuses(t *testing.T) {
	for _, secondDissent := range []bool{false, true} {
		name := "pending_to_accepted"
		wantFinal := nex.QuorumAccepted
		if secondDissent {
			name = "pending_to_rejected"
			wantFinal = nex.QuorumRejected
		}
		t.Run(name, func(t *testing.T) {
			baseAdapter, baseReq, _, trace := claimFixture(t)
			w2, err := nex.NewIdentity()
			if err != nil {
				t.Fatal(err)
			}
			w2Pub, _ := w2.Public()
			baseReq.Participants = append(baseReq.Participants, w2Pub)
			baseReq.AdmitActors = append(baseReq.AdmitActors, lifecycle.ClaimActor{Name: "w2", Public: w2Pub})
			baseReq.Witnesses = append(baseReq.Witnesses, lifecycle.ClaimWitness{Name: "w2", PublicID: w2Pub.ID()})
			baseReq.RequiredWitnessIDs = append(baseReq.RequiredWitnessIDs, w2Pub.ID())
			baseAdapter.Signers["w2"] = claimTestSigner{w2, trace, "w2"}

			claimed, err := baseAdapter.CommitClaim(baseReq)
			if err != nil {
				t.Fatal(err)
			}
			reports := ReportAdapter{Stores: baseAdapter.Stores, Artifacts: &reportTestArtifacts{}, Signer: baseAdapter.Signers["worker"]}
			arts, err := reports.StoreArtifacts(lifecycle.ReportArtifactCommand{Content: "work", MediaType: "text/markdown"})
			if err != nil {
				t.Fatal(err)
			}
			reported, err := commitPreparedReportForTest(reports, lifecycle.ReportCommit{
				TaskName: "task", ProtocolID: claimed.Lease.ProtocolID, Scope: "scope", Slot: "report", Purpose: "work",
				Expected: lifecycle.TaskVersion{Generation: 1}, Height: 3, Worker: baseReq.Worker, Outcome: nex.WorkCompleted, Artifacts: arts,
			})
			if err != nil {
				t.Fatal(err)
			}
			rawSpec, rawPreTranscript, _, _, err := baseAdapter.Stores.Protocols.ExportSignedBytes(claimed.Lease.ProtocolID)
			if err != nil {
				t.Fatal(err)
			}
			preExec, err := nex.DecodeProtocolV3TranscriptStrict(rawPreTranscript)
			if err != nil {
				t.Fatal(err)
			}
			if preExec.Stages[0].Status != "" {
				t.Fatalf("pre-review stage status = %q, want empty", preExec.Stages[0].Status)
			}

			r1 := ReviewAdapter{Protocols: baseAdapter.Stores.Protocols, Witness: baseAdapter.Signers["witness"]}
			if _, err := r1.CommitReview(lifecycle.ReviewCommit{
				TaskName: "task", Caller: "witness", ProtocolID: claimed.Lease.ProtocolID,
				ActorID: baseReq.RequiredWitnessIDs[0], Scope: "scope", ReportHash: reported.Report.Digest,
				AssessmentHash: nex.Hash("ok-1"), Generation: 1, Height: 4,
			}); err != nil {
				t.Fatal(err)
			}
			_, rawMidTranscript, _, _, err := baseAdapter.Stores.Protocols.ExportSignedBytes(claimed.Lease.ProtocolID)
			if err != nil {
				t.Fatal(err)
			}
			spec, _ := nex.DecodeProtocolSpecV3Strict(rawSpec)
			midExec, _ := nex.DecodeProtocolV3TranscriptStrict(rawMidTranscript)
			if err := nex.VerifyProtocolV3Transcript(spec, midExec); err != nil {
				t.Fatalf("Verify mid transcript: %v", err)
			}
			if midExec.Stages[0].Status != nex.QuorumPending {
				t.Fatalf("1/2 stage status = %q, want %q", midExec.Stages[0].Status, nex.QuorumPending)
			}

			r2 := ReviewAdapter{Protocols: baseAdapter.Stores.Protocols, Witness: baseAdapter.Signers["w2"]}
			if _, err := r2.CommitReview(lifecycle.ReviewCommit{
				TaskName: "task", Caller: "w2", ProtocolID: claimed.Lease.ProtocolID,
				ActorID: w2Pub.ID(), Scope: "scope", ReportHash: reported.Report.Digest,
				AssessmentHash: nex.Hash("rev-2"), Generation: 1, Height: 5, Dissent: secondDissent,
			}); err != nil {
				t.Fatal(err)
			}
			_, rawFinalTranscript, _, _, err := baseAdapter.Stores.Protocols.ExportSignedBytes(claimed.Lease.ProtocolID)
			if err != nil {
				t.Fatal(err)
			}
			finalExec, _ := nex.DecodeProtocolV3TranscriptStrict(rawFinalTranscript)
			if err := nex.VerifyProtocolV3Transcript(spec, finalExec); err != nil {
				t.Fatalf("Verify final transcript: %v", err)
			}
			if finalExec.Stages[0].Status != wantFinal {
				t.Fatalf("2/2 stage status = %q, want %q", finalExec.Stages[0].Status, wantFinal)
			}
		})
	}
}
