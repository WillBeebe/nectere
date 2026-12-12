package commitment

import (
	"errors"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

type resolveClaimReader struct {
	*claimTestRecorder
}

func (r resolveClaimReader) Claim(string) (nex.ClaimRequest, []byte, bool) {
	*r.trace = append(*r.trace, "read-claim")
	return r.request, r.signature, true
}

type resolveTraceCoordination struct {
	ResolveCoordination
	trace     *[]string
	exportErr error
}

func (s resolveTraceCoordination) Finalize(lease nex.TaskLease, head string, height uint64) (nex.TaskResult, error) {
	*s.trace = append(*s.trace, "finalize")
	return s.ResolveCoordination.Finalize(lease, head, height)
}

func (s resolveTraceCoordination) ExportHandoffRaw(req nex.ClaimRequest, signature []byte) (nex.TaskHandoff, error) {
	*s.trace = append(*s.trace, "export")
	if s.exportErr != nil {
		return nex.TaskHandoff{}, s.exportErr
	}
	return s.ResolveCoordination.ExportHandoffRaw(req, signature)
}

type resolveCompleter struct{ trace *[]string }

func (c resolveCompleter) CompleteTask(string, nex.TaskOutcome, string) ([]string, error) {
	*c.trace = append(*c.trace, "complete-projection")
	return nil, errors.New("optional projection unavailable")
}

type resolveArtifactStore struct {
	trace *[]string
	fail  error
}

func (s resolveArtifactStore) Put(data []byte, mediaType string) (nex.ArtifactRef, error) {
	*s.trace = append(*s.trace, "put-partial")
	return nex.ArtifactRef{Digest: nex.Hash(data), Size: uint64(len(data)), MediaType: mediaType}, s.fail
}

func resolveFixture(t *testing.T, outcome string) (ResolveAdapter, lifecycle.ResolveCommit, *claimTestRecorder, *[]string) {
	t.Helper()
	claimAdapter, claim, recorder, trace := claimFixture(t)
	claimed, err := claimAdapter.CommitClaim(claim)
	if err != nil {
		t.Fatal(err)
	}
	req := lifecycle.ResolveCommit{TaskName: claim.TaskName, TaskID: claim.TaskID, ProtocolID: claimed.Lease.ProtocolID, Scope: "scope", Lease: claimed.Lease,
		Expected:      lifecycle.TaskVersion{Generation: claimed.Lease.Generation, ProtocolHead: claimed.ProtocolHead, Status: model.TaskStatusActive},
		CoordinatorID: claim.Coordinator.ID(), WorkerID: claim.Worker.ID(), ResolverID: claim.Coordinator.ID(), ResolverGrant: "owner",
		Outcome: outcome, Reason: "checked result", AttemptHeight: 5, ReturnByHeight: claim.ReturnBy,
		Outputs: []string{"report"}, FailureOutputs: []string{"partial"}}
	adapter := ResolveAdapter{Protocols: claimAdapter.Stores.Protocols, Coordination: resolveTraceCoordination{ResolveCoordination: claimAdapter.Stores.Coordination, trace: trace},
		Artifacts: resolveArtifactStore{trace: trace}, Claims: resolveClaimReader{recorder}, Complete: resolveCompleter{trace},
		Coordinator: claimAdapter.Signers[model.RoleCoordinator], Worker: claimAdapter.Signers["worker"], Resolver: claimAdapter.Signers[model.RoleCoordinator]}
	if outcome == "incomplete" {
		req.PartialNote = "partial work preserved"
	} else {
		ref := nex.ArtifactRef{Digest: nex.Hash("artifact"), Size: 8, MediaType: "text/plain"}
		req.Artifacts = map[string]nex.ArtifactRef{"report": ref, "partial": ref}
		req.PrimaryDigest = ref.Digest
		report := nex.WorkReport{Outcome: nex.WorkCompleted, Stage: "work", ReasonHash: nex.Hash("work"), Evidence: []string{ref.Digest},
			Resources: []nex.ResourceUse{{Resource: "tokens", Used: 17}},
			Manifest:  &nex.EvidenceManifest{Outputs: []nex.NamedArtifact{{Name: "report", Ref: ref}, {Name: "partial", Ref: ref}}, MethodHash: nex.Hash("method")}}
		req.ReportHash = nex.Hash(report)
		_, err := claimAdapter.Stores.Protocols.Transact(req.ProtocolID, 4,
			func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
				cmd := nex.ProtocolCommand{ProtocolID: req.ProtocolID, Head: view.Head, Actor: claim.Worker.ID(), GrantID: "worker", Scope: req.Scope, Action: "report", RequestID: "report", Height: 4, Report: &report}
				sig, err := adapter.Worker.SignDomain("protocol", cmd)
				return cmd, sig, true, err
			},
			func(view nex.ProtocolView) (nex.ProtocolCommand, []byte, bool, error) {
				cmd := nex.ProtocolCommand{ProtocolID: req.ProtocolID, Head: view.Head, Actor: claim.Witnesses[0].PublicID, GrantID: "witness-witness", Scope: req.Scope, Action: "review", RequestID: "review", Height: 4,
					Review: &nex.WitnessReview{ReportHash: req.ReportHash, AssessmentHash: nex.Hash("review")}}
				sig, err := claimAdapter.Signers["witness"].SignDomain("protocol", cmd)
				return cmd, sig, true, err
			})
		if err != nil {
			t.Fatal(err)
		}
	}
	*trace = nil
	return adapter, req, recorder, trace
}

func TestResolveCommitSignedOutcomesAndOrdering(t *testing.T) {
	for _, outcome := range []string{"accept", "reject", "incomplete"} {
		t.Run(outcome, func(t *testing.T) {
			adapter, req, recorder, trace := resolveFixture(t, outcome)
			receipt, err := adapter.CommitResolve(req)
			if err != nil {
				t.Fatal(err)
			}
			handoff, err := adapter.Coordination.(resolveTraceCoordination).ResolveCoordination.ExportHandoffRaw(recorder.request, recorder.signature)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = nex.VerifyTaskHandoff(handoff, req.TaskID, nex.Hash(receipt.Result)); err != nil {
				t.Fatal(err)
			}
			wantOutcome := nex.TaskAccepted
			if outcome == "reject" {
				wantOutcome = nex.TaskRejected
			} else if outcome == "incomplete" {
				wantOutcome = nex.TaskIncomplete
			}
			if receipt.Result.Outcome != wantOutcome || receipt.Result.Head != receipt.FinalHead {
				t.Fatalf("bad finalized result: %+v", receipt)
			}
			view, err := adapter.Protocols.View(req.ProtocolID)
			if err != nil {
				t.Fatal(err)
			}
			if outcome == "incomplete" {
				if receipt.AddedPartialSlot != "partial" || receipt.FinalizeHeight != req.ReturnByHeight || len(receipt.IncompleteObligations) == 0 || view.Incomplete == nil {
					t.Fatalf("lost incomplete evidence/deadline: %+v", receipt)
				}
				if !reflect.DeepEqual(*trace, []string{"put-partial", "coordinator:protocol", "finalize", "read-claim", "export"}) {
					t.Fatalf("incomplete ordering changed: %v", *trace)
				}
			} else {
				if view.Return == nil || len(view.Return.Resources) != 1 || view.Return.Resources[0].Used != 17 || len(view.Return.Evidence) != 1 || receipt.FinalizeHeight != 5 {
					t.Fatalf("return lost report evidence/resources: %+v", view.Return)
				}
				if !reflect.DeepEqual(*trace, []string{"coordinator:protocol", "worker:protocol", "finalize", "complete-projection", "read-claim", "export"}) {
					t.Fatalf("resolve ordering changed: %v", *trace)
				}
				last := handoff.Protocol.Events[len(handoff.Protocol.Events)-2:]
				if last[0].Command.RequestID != "resolve-task-g1" || last[1].Command.RequestID != "return-task-g1" || last[0].Command.GrantID != "owner" || last[1].Command.GrantID != "worker" {
					t.Fatalf("signed resolve identity changed: %+v", last)
				}
			}
		})
	}
}

func TestResolveFailuresDoNotReturnSuccessReceipts(t *testing.T) {
	t.Run("artifact failure precedes protocol writes", func(t *testing.T) {
		adapter, req, _, trace := resolveFixture(t, "incomplete")
		sentinel := errors.New("artifact disk unavailable")
		adapter.Artifacts = resolveArtifactStore{trace: trace, fail: sentinel}
		receipt, err := adapter.CommitResolve(req)
		if !errors.Is(err, sentinel) || receipt.FinalHead != "" || !reflect.DeepEqual(*trace, []string{"put-partial"}) {
			t.Fatalf("artifact failure leaked success: %+v %v %v", receipt, err, *trace)
		}
	})
	t.Run("handoff failure remains an observable partial commit", func(t *testing.T) {
		adapter, req, _, trace := resolveFixture(t, "accept")
		sentinel := errors.New("handoff read unavailable")
		coord := adapter.Coordination.(resolveTraceCoordination)
		coord.exportErr = sentinel
		adapter.Coordination = coord
		receipt, err := adapter.CommitResolve(req)
		if !errors.Is(err, sentinel) || receipt.FinalHead != "" {
			t.Fatalf("handoff failure leaked success: %+v %v", receipt, err)
		}
		view, err := adapter.Protocols.View(req.ProtocolID)
		if err != nil || view.Return == nil {
			t.Fatalf("committed return disappeared after export failure: %+v %v", view, err)
		}
		if _, err := coord.ResolveCoordination.Finalize(req.Lease, view.Head, req.AttemptHeight); err != nil {
			t.Fatalf("finalized result should remain discoverable: %v (%v)", err, *trace)
		}
	})
}

func TestResolveEvidencePreservesNilAndEmptyWireShape(t *testing.T) {
	for _, tc := range []struct{ in, want []string }{
		{nil, nil}, {[]string{}, nil}, {[]string{"", " "}, []string{}},
		{[]string{" b ", "a", "b", ""}, []string{"a", "b"}},
	} {
		if got := resolveUniqueStrings(tc.in); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("evidence(%#v) = %#v, want %#v", tc.in, got, tc.want)
		}
	}
}
