package commitment

import (
	"errors"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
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
	return ReviewAdapter{Protocols: claims.Stores.Protocols, Witness: claims.Signers["witness"]}, lifecycle.ReviewCommit{TaskName: "task", Caller: "witness", ProtocolID: claimed.Lease.ProtocolID, ActorID: claim.Witnesses[0].PublicID, Scope: "scope", ReportHash: nex.Hash(reported.Report), AssessmentHash: nex.Hash("checked"), Generation: 1, Height: 4, Attestation: &nex.ExecutionAttestation{ProviderFamily: "anthropic", MetadataHash: nex.Hash("server-metadata")}}, reported.ProtocolHead, trace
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
	bundle, err := adapter.Protocols.Export(req.ProtocolID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = nex.VerifyProtocolBundle(bundle, req.ProtocolID, receipt.Head); err != nil {
		t.Fatal(err)
	}
	if len(bundle.Events) != 6 {
		t.Fatalf("review append count %d", len(bundle.Events))
	}
	event := bundle.Events[len(bundle.Events)-1]
	cmd := event.Command
	if cmd.Head != priorHead || cmd.RequestID != "review-task-witness-g1" || cmd.Height != 4 || cmd.Action != "review" || cmd.Actor != req.ActorID || cmd.GrantID != "witness-witness" || cmd.Scope != "scope" || cmd.Review.ReportHash != req.ReportHash || cmd.Review.AssessmentHash != req.AssessmentHash || cmd.Review.Dissent || !reflect.DeepEqual(cmd.Review.Attestation, req.Attestation) {
		t.Fatalf("signed review command changed: %+v", cmd)
	}
	if !reflect.DeepEqual(*trace, []string{"witness:protocol"}) || nex.Hash(req) != requestHash {
		t.Fatalf("signing changed request/order: %v", *trace)
	}
	// A duplicate must never append a second review, whether Nexum returns its
	// idempotent receipt or rejects an already-reviewed witness.
	_, _ = adapter.CommitReview(req)
	after, err := adapter.Protocols.Export(req.ProtocolID)
	if err != nil || len(after.Events) != len(bundle.Events) {
		t.Fatalf("duplicate review appended: events=%d err=%v", len(after.Events), err)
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
	bundle, err := adapter.Protocols.Export(req.ProtocolID)
	if err != nil || len(bundle.Events) != 5 {
		t.Fatalf("failed signer appended review: %d %v", len(bundle.Events), err)
	}
	if _, err = (ReviewAdapter{}).CommitReview(req); err == nil {
		t.Fatal("missing capabilities accepted")
	}
}
