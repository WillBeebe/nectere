package commitment

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

type reportTestArtifacts struct {
	blobs map[string][]byte
	puts  []string
	fail  string
}

func (s *reportTestArtifacts) Put(content []byte, mediaType string) (nex.ArtifactRef, error) {
	s.puts = append(s.puts, string(content))
	if string(content) == s.fail {
		return nex.ArtifactRef{}, errors.New("artifact write failed")
	}
	if s.blobs == nil {
		s.blobs = make(map[string][]byte)
	}
	sum := sha256.Sum256(content)
	digest := hex.EncodeToString(sum[:])
	s.blobs[digest] = append([]byte(nil), content...)
	return nex.ArtifactRef{Digest: digest, Size: uint64(len(content)), MediaType: mediaType}, nil
}

func (s *reportTestArtifacts) GetByDigest(digest string) ([]byte, error) {
	if raw, ok := s.blobs[digest]; ok {
		return append([]byte(nil), raw...), nil
	}
	return nil, errors.New("verified input unavailable")
}

func TestReportArtifactsOrderingIsolationAndPartialFailure(t *testing.T) {
	arts := &reportTestArtifacts{}
	adapter := ReportAdapter{Artifacts: arts}
	prior := map[string]nex.ArtifactRef{"staged": {Digest: "prior"}}
	req := lifecycle.ReportArtifactCommand{Content: "primary", MediaType: "text/markdown", AdditionalSlots: map[string]string{"z": "last", "a": "first"}, StagedArtifacts: prior}
	got, err := adapter.StoreArtifacts(req)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(arts.puts, []string{"primary", "first", "last"}) || len(got.AdditionalArtifacts) != 2 || got.StagedArtifacts["staged"].Digest != "prior" {
		t.Fatalf("slot artifact order changed: %+v %v", got, arts.puts)
	}
	got.StagedArtifacts["staged"] = nex.ArtifactRef{Digest: "changed"}
	if prior["staged"].Digest != "prior" {
		t.Fatal("artifact result aliases prior staged state")
	}
	arts = &reportTestArtifacts{fail: "first"}
	adapter.Artifacts = arts
	if _, err := adapter.StoreArtifacts(req); err == nil || !strings.Contains(err.Error(), `additional slot "a"`) {
		t.Fatalf("missing secondary slot failure: %v", err)
	}
	if !reflect.DeepEqual(arts.puts, []string{"primary", "first"}) || len(arts.blobs) != 1 {
		t.Fatal("failed artifact stage did not preserve original partial-write semantics")
	}
}

func TestPrepareReportBundlesDeclaredAndAdditionalSlotsDeterministically(t *testing.T) {
	arts := &reportTestArtifacts{}
	adapter := ReportAdapter{Artifacts: arts} // Payload preparation needs no protocol-store lease.
	a, _ := arts.Put([]byte("a"), "text/markdown")
	b, _ := arts.Put([]byte("b"), "text/markdown")
	extra, _ := arts.Put([]byte("extra"), "text/markdown")
	prepared, err := adapter.StoreArtifacts(lifecycle.ReportArtifactCommand{
		Content: "primary", MediaType: "text/markdown", StagedArtifacts: map[string]nex.ArtifactRef{"decl_a": a, "decl_b": b},
		AdditionalSlots: map[string]string{"new_z": "z", "new_a": "a"},
	})
	if err != nil {
		t.Fatal(err)
	}
	report, err := adapter.PrepareReportV3(lifecycle.ReportCommit{
		TaskName: "task", Slot: "report", Purpose: "purpose", Summary: " ", Outcome: nex.WorkCompleted, Artifacts: prepared,
		AllowedSlots: []string{"report", "decl_b", "decl_a"}, ExtraOutputs: []nex.NamedArtifact{{Name: "rollup", Ref: extra}},
		ExtraEvidence: []string{a.Digest, extra.Digest, "", extra.Digest},
	})
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, len(report.Manifest.Outputs))
	for i, output := range report.Manifest.Outputs {
		names[i] = output.Name
	}
	if !reflect.DeepEqual(names, []string{"report", "decl_b", "decl_a", "new_a", "new_z", "rollup"}) {
		t.Fatalf("output slot order changed: %v", names)
	}
	wantEvidence := []string{prepared.Primary.Digest, b.Digest, a.Digest, prepared.AdditionalArtifacts["new_z"].Digest, extra.Digest}
	if !reflect.DeepEqual(report.Evidence, wantEvidence) || report.ReasonHash != nex.Hash("purpose") || report.Manifest.MethodHash != nex.Hash("nectere-swarm-worker") {
		t.Fatalf("evidence order/deduplication or summary fallback changed: %+v", report)
	}
}

func TestStoreContributionPreservesArtifactErrorContext(t *testing.T) {
	adapter := ReportAdapter{Artifacts: &reportTestArtifacts{fail: "broken"}}
	if _, err := adapter.StoreContribution("secondary", "broken", "text/markdown"); err == nil || err.Error() != `store contribution slot "secondary": artifact write failed` {
		t.Fatalf("contribution storage failure changed: %v", err)
	}
}

func reportFixture(t *testing.T) (ReportAdapter, lifecycle.ReportCommit) {
	t.Helper()
	claims, claim, _, _ := claimFixture(t)
	claim.TokenLimit = 100
	receipt, err := claims.CommitClaim(claim)
	if err != nil {
		t.Fatal(err)
	}
	arts := &reportTestArtifacts{}
	adapter := ReportAdapter{Stores: claims.Stores, Artifacts: arts, Signer: claims.Signers["worker"]}
	prepared, err := adapter.StoreArtifacts(lifecycle.ReportArtifactCommand{Content: "completed report", MediaType: "text/markdown"})
	if err != nil {
		t.Fatal(err)
	}
	return adapter, lifecycle.ReportCommit{TaskName: "task", ProtocolID: receipt.Lease.ProtocolID, Scope: "scope", Slot: "report", Purpose: "perform work", Summary: "finished", Expected: lifecycle.TaskVersion{Generation: 1, ProtocolHead: receipt.ProtocolHead}, Height: 3, Worker: claim.Worker, Outcome: nex.WorkCompleted, Artifacts: prepared, AllowedSlots: []string{"report"}, TokenTotal: 500}
}

func TestReportCommitSignedPayloadResourceClampAndPinnedInputs(t *testing.T) {
	adapter, req := reportFixture(t)
	input, err := adapter.Artifacts.Put([]byte("upstream"), "text/markdown")
	if err != nil {
		t.Fatal(err)
	}
	req.PinnedDependencies = []nex.TaskDependency{{Input: "source", Digest: input.Digest}}
	req.ExtraEvidence = []string{input.Digest, req.Artifacts.Primary.Digest, "", input.Digest}
	req.ManifestClaims = []string{nex.Hash("claim")}
	req.Attestation = &nex.ExecutionAttestation{ProviderFamily: "provider", MetadataHash: nex.Hash("server-owned")}
	receipt, err := commitPreparedReportForTest(adapter, req)
	if err != nil {
		t.Fatal(err)
	}
	report := receipt.Payload
	if receipt.Generation != 1 || receipt.ProtocolID != req.ProtocolID || receipt.ProtocolHead == "" || receipt.StageID != "work" || report.ReasonHash != nex.Hash("finished") || len(report.Evidence) != 2 || len(report.Manifest.Inputs) != 1 || report.Manifest.Inputs[0].Ref != input || len(report.Manifest.Outputs) != 1 || report.Manifest.Outputs[0].Ref != req.Artifacts.Primary {
		t.Fatalf("report payload changed: %+v", receipt)
	}
	rawSpec, rawTranscript, _, _, err := adapter.Stores.Protocols.ExportSignedBytes(req.ProtocolID)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := nex.DecodeProtocolSpecV3Strict(rawSpec)
	if err != nil {
		t.Fatal(err)
	}
	exec, err := nex.DecodeProtocolV3TranscriptStrict(rawTranscript)
	if err != nil {
		t.Fatal(err)
	}
	if err := nex.VerifyProtocolV3Transcript(spec, exec); err != nil {
		t.Fatal(err)
	}
	if len(exec.Stages) != 1 || exec.Stages[0].Report == nil || exec.Stages[0].Report.Digest != report.Digest || exec.Stages[0].Report.WorkerID != req.Worker.ID() {
		t.Fatalf("signed stage report changed: %+v", exec)
	}
	receipt.Payload.Manifest.Claims[0] = "changed"
	receipt.Payload.Attestation.MetadataHash = "changed"
	if req.ManifestClaims[0] != nex.Hash("claim") || req.Attestation.MetadataHash != nex.Hash("server-owned") {
		t.Fatal("report receipt aliases mutable command inputs")
	}
	rawSpec2, rawTranscript2, _, _, err := adapter.Stores.Protocols.ExportSignedBytes(req.ProtocolID)
	if err != nil {
		t.Fatal(err)
	}
	spec2, _ := nex.DecodeProtocolSpecV3Strict(rawSpec2)
	exec2, _ := nex.DecodeProtocolV3TranscriptStrict(rawTranscript2)
	if err := nex.VerifyProtocolV3Transcript(spec2, exec2); err != nil {
		t.Fatalf("mutating report receipt changed persisted protocol: %v", err)
	}
}

func TestReportCommitMissingInputAndSignerFailureDoNotAppend(t *testing.T) {
	adapter, req := reportFixture(t)
	req.PinnedDependencies = []nex.TaskDependency{{Input: "source", Digest: nex.Hash("missing")}}
	if _, err := commitPreparedReportForTest(adapter, req); err == nil || !strings.Contains(err.Error(), "verify pinned upstream input") {
		t.Fatalf("missing input error lost: %v", err)
	}
	_, rawTranscript, _, _, err := adapter.Stores.Protocols.ExportSignedBytes(req.ProtocolID)
	if err != nil || len(rawTranscript) != 0 {
		t.Fatalf("failed input verification appended a transcript: len=%d err=%v", len(rawTranscript), err)
	}
	req.PinnedDependencies = nil
	sentinel := errors.New("scoped signer unavailable")
	adapter.Signer = reportErrorSigner{sentinel}
	if _, err := commitPreparedReportForTest(adapter, req); !errors.Is(err, sentinel) {
		t.Fatalf("signer failure lost: %v", err)
	}
	_, rawTranscript, _, _, err = adapter.Stores.Protocols.ExportSignedBytes(req.ProtocolID)
	if err != nil || len(rawTranscript) != 0 {
		t.Fatal("failed signature appended a transcript")
	}
}

type reportErrorSigner struct{ err error }

func (s reportErrorSigner) SignDomain(string, any) ([]byte, error) { return nil, s.err }
func (s reportErrorSigner) SignTaskClaimV3(nex.TaskClaimV3) (nex.TaskClaimV3, error) {
	return nex.TaskClaimV3{}, s.err
}
func (s reportErrorSigner) SignStageReport(nex.StageReport) (nex.StageReport, error) {
	return nex.StageReport{}, s.err
}
func (s reportErrorSigner) SignGradedReview(nex.GradedReview) (nex.GradedReview, error) {
	return nex.GradedReview{}, s.err
}
func (s reportErrorSigner) SignTaskTerminalBindingV3(nex.TaskTerminalBindingV3) (nex.TaskTerminalBindingV3, error) {
	return nex.TaskTerminalBindingV3{}, s.err
}

func commitPreparedReportForTest(adapter ReportAdapter, req lifecycle.ReportCommit) (ReportReceiptV3, error) {
	report, err := adapter.PrepareReportV3(req)
	if err != nil {
		return ReportReceiptV3{}, err
	}
	return adapter.CommitPreparedReportV3(req, report)
}
