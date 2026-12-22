package commitment

import (
	"errors"
	"reflect"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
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
	trace       *[]string
	finalizeErr error
	exportErr   error
}

func (s resolveTraceCoordination) Finalize(lease nex.TaskLease, head string, height uint64) (nex.TaskResult, error) {
	*s.trace = append(*s.trace, "finalize")
	if s.finalizeErr != nil {
		return nex.TaskResult{}, s.finalizeErr
	}
	return s.ResolveCoordination.Finalize(lease, head, height)
}

func (s resolveTraceCoordination) ExportHandoffV3(claim nex.TaskClaimV3, expectedHead string, sodCtx nex.TrustedSoDContextV3) (nex.TaskHandoffV3, error) {
	*s.trace = append(*s.trace, "export")
	if s.exportErr != nil {
		return nex.TaskHandoffV3{}, s.exportErr
	}
	return s.ResolveCoordination.ExportHandoffV3(claim, expectedHead, sodCtx)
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
		rawSpec, _, _, _, sErr := claimAdapter.Stores.Protocols.ExportSignedBytes(req.ProtocolID)
		if sErr != nil {
			t.Fatal(sErr)
		}
		spec, _ := nex.DecodeProtocolSpecV3Strict(rawSpec)
		specDigest, _ := spec.Digest()
		reportDigest := nex.Hash("work:" + ref.Digest)
		signedReport, err := claimAdapter.Signers["worker"].(SignerV3).SignStageReport(nex.StageReport{
			ProtocolID:  req.ProtocolID,
			SpecDigest:  specDigest,
			StageID:     "work",
			WorkerID:    claim.Worker.ID(),
			Digest:      reportDigest,
			Summary:     "work",
			SubmittedAt: 4,
		})
		if err != nil {
			t.Fatal(err)
		}
		challengeDigest, _ := nex.ComputeReviewChallengeDigest(spec, "work", reportDigest)
		signedRev, err := claimAdapter.Signers["witness"].(SignerV3).SignGradedReview(nex.GradedReview{
			ProtocolID:       req.ProtocolID,
			StageID:          "work",
			TargetDigest:     reportDigest,
			ReviewerID:       claim.Witnesses[0].PublicID,
			Severity:         nex.SeverityAdvisory,
			Approve:          true,
			Score:            1.0,
			Assessment:       "checked",
			AssessmentDigest: nex.Hash("checked"),
			ChallengeDigest:  challengeDigest,
		})
		if err != nil {
			t.Fatal(err)
		}
		req.ReportHash = reportDigest
		if _, err := claimAdapter.Stores.Protocols.RecordTranscript(req.ProtocolID, nex.ProtocolV3Transcript{
			ProtocolID: req.ProtocolID,
			Stages: []nex.StageExecution{{
				StageID: "work",
				Report:  &signedReport,
				Reviews: []nex.GradedReview{signedRev},
			}},
		}, nil, nex.TrustedSoDContextV3{}); err != nil {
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
			claimV3, ok := recorder.ClaimV3(req.ProtocolID)
			if !ok {
				t.Fatal("missing TaskClaimV3 in recorder")
			}
			handoff, err := adapter.Coordination.(resolveTraceCoordination).ResolveCoordination.ExportHandoffV3(claimV3, receipt.FinalHead, nex.TrustedSoDContextV3{})
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err = nex.VerifyTaskHandoffV3(handoff, nex.TaskHandoffV3Pins{ExpectedTaskID: req.TaskID, ExpectedResultHash: nex.Hash(receipt.Result)}); err != nil {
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
			idx, err := adapter.Protocols.View(req.ProtocolID)
			if err != nil {
				t.Fatal(err)
			}
			if outcome == "incomplete" {
				if receipt.AddedPartialSlot != "partial" || receipt.FinalizeHeight != req.ReturnByHeight || len(receipt.IncompleteObligations) == 0 || idx.ProtocolPhase != "incomplete" {
					t.Fatalf("lost incomplete evidence/deadline: %+v %+v", receipt, idx)
				}
				if !reflect.DeepEqual(*trace, []string{"put-partial", "coordinator:terminal_v3", "finalize", "export"}) {
					t.Fatalf("incomplete ordering changed: %v", *trace)
				}
			} else {
				if idx.ProtocolPhase != "complete" || receipt.FinalizeHeight != 5 || len(handoff.Terminal.Artifacts) == 0 {
					t.Fatalf("return lost V3 terminal artifacts: %+v", handoff.Terminal)
				}
				if !reflect.DeepEqual(*trace, []string{"read-claim", "coordinator:terminal_v3", "finalize", "complete-projection", "export"}) {
					t.Fatalf("resolve ordering changed: %v", *trace)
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
		bundle, err := adapter.Protocols.ExportBundle(req.ProtocolID)
		if err != nil || bundle.Terminal.Outcome != nex.TaskAccepted {
			t.Fatalf("committed V3 terminal disappeared after export failure: %+v %v", bundle, err)
		}
		idx, err := adapter.Protocols.View(req.ProtocolID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := coord.ResolveCoordination.Finalize(req.Lease, idx.TerminalHead, req.AttemptHeight); err != nil {
			t.Fatalf("finalized result should remain discoverable: %v (%v)", err, *trace)
		}
	})
}

func TestResolveRetriesAfterCommittedProtocolConflict(t *testing.T) {
	sentinel := errors.New("temporary finalize failure")

	t.Run("matching retry with different reason resumes and succeeds", func(t *testing.T) {
		adapter, req, _, _ := resolveFixture(t, "accept")
		coord := adapter.Coordination.(resolveTraceCoordination)
		coord.finalizeErr = sentinel
		adapter.Coordination = coord
		if _, err := adapter.CommitResolve(req); !errors.Is(err, sentinel) {
			t.Fatalf("first CommitResolve err = %v, want %v", err, sentinel)
		}

		coord.finalizeErr = nil
		adapter.Coordination = coord
		req.Reason = "retry with updated explanation"
		req.AttemptHeight = 4 // lower than committed height 5; must raise to existing.Height
		receipt, err := adapter.CommitResolve(req)
		if err != nil {
			t.Fatalf("retry CommitResolve failed: %v", err)
		}
		if receipt.Result.Outcome != nex.TaskAccepted || receipt.FinalizeHeight != 5 {
			t.Fatalf("unexpected retry receipt: %+v", receipt)
		}
	})

	t.Run("persistent finalize error is surfaced instead of ErrOperationConflict", func(t *testing.T) {
		adapter, req, _, _ := resolveFixture(t, "accept")
		coord := adapter.Coordination.(resolveTraceCoordination)
		coord.finalizeErr = sentinel
		adapter.Coordination = coord
		if _, err := adapter.CommitResolve(req); !errors.Is(err, sentinel) {
			t.Fatalf("first CommitResolve err = %v, want %v", err, sentinel)
		}

		req.Reason = "retry while finalize remains broken"
		_, err := adapter.CommitResolve(req)
		if !errors.Is(err, sentinel) || errors.Is(err, nex.ErrOperationConflict) {
			t.Fatalf("retry CommitResolve err = %v, want sentinel %v without ErrOperationConflict", err, sentinel)
		}
	})

	t.Run("mismatched outcome still returns ErrOperationConflict", func(t *testing.T) {
		adapter, req, _, _ := resolveFixture(t, "accept")
		coord := adapter.Coordination.(resolveTraceCoordination)
		coord.finalizeErr = sentinel
		adapter.Coordination = coord
		if _, err := adapter.CommitResolve(req); !errors.Is(err, sentinel) {
			t.Fatalf("first CommitResolve err = %v, want %v", err, sentinel)
		}

		coord.finalizeErr = nil
		adapter.Coordination = coord
		req.Outcome = "reject"
		req.Reason = "conflicting reject"
		if _, err := adapter.CommitResolve(req); !errors.Is(err, nex.ErrOperationConflict) {
			t.Fatalf("mismatched outcome err = %v, want ErrOperationConflict", err)
		}
	})

	t.Run("mismatched disposition still returns ErrOperationConflict", func(t *testing.T) {
		adapter, req, _, _ := resolveFixture(t, "reject")
		coord := adapter.Coordination.(resolveTraceCoordination)
		coord.finalizeErr = sentinel
		adapter.Coordination = coord
		if _, err := adapter.CommitResolve(req); !errors.Is(err, sentinel) {
			t.Fatalf("first CommitResolve err = %v, want %v", err, sentinel)
		}

		coord.finalizeErr = nil
		adapter.Coordination = coord
		req.Disposition = "refuse"
		req.Reason = "conflicting disposition"
		if _, err := adapter.CommitResolve(req); !errors.Is(err, nex.ErrOperationConflict) {
			t.Fatalf("mismatched disposition err = %v, want ErrOperationConflict", err)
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

func TestResolvePreservesExtraArtifactsAndCanonicalOrdering(t *testing.T) {
	for _, outcome := range []string{"accept", "reject"} {
		t.Run(outcome, func(t *testing.T) {
			adapter, req, recorder, _ := resolveFixture(t, outcome)
			childDigest := nex.Hash("child-rollup-c1")
			archiveDigest := nex.Hash("remote-proof-archive-c1")
			extraDigest := nex.Hash("a-extra")
			req.Artifacts["child_rollup:c1"] = nex.ArtifactRef{Digest: childDigest, Size: 12, MediaType: "application/json"}
			req.Artifacts["remote_proof_archive:c1"] = nex.ArtifactRef{Digest: archiveDigest, Size: 24, MediaType: "application/json"}
			req.Artifacts["a_extra"] = nex.ArtifactRef{Digest: extraDigest, Size: 7, MediaType: "text/plain"}
			req.Artifacts["empty_ignored"] = nex.ArtifactRef{Digest: "", Size: 0, MediaType: "text/plain"}
			if outcome == "accept" {
				req.Outputs = []string{"report", "z_target_only"}
			} else {
				req.FailureOutputs = []string{"partial", "z_target_only"}
			}

			receipt, err := adapter.CommitResolve(req)
			if err != nil {
				t.Fatal(err)
			}
			claimV3, ok := recorder.ClaimV3(req.ProtocolID)
			if !ok {
				t.Fatal("missing TaskClaimV3 in recorder")
			}
			handoff, err := adapter.Coordination.(resolveTraceCoordination).ResolveCoordination.ExportHandoffV3(claimV3, receipt.FinalHead, nex.TrustedSoDContextV3{})
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err = nex.VerifyTaskHandoffV3(handoff, nex.TaskHandoffV3Pins{ExpectedTaskID: req.TaskID, ExpectedResultHash: nex.Hash(receipt.Result)}); err != nil {
				t.Fatal(err)
			}

			wantSlots := []string{"a_extra", "child_rollup:c1", "partial", "remote_proof_archive:c1", "report", "z_target_only"}
			wantDigests := []string{extraDigest, childDigest, req.PrimaryDigest, archiveDigest, req.PrimaryDigest, req.PrimaryDigest}

			gotOutputs := handoff.Terminal.Manifest.Outputs
			gotArtifacts := handoff.Terminal.Artifacts
			if len(gotOutputs) != len(wantSlots) {
				t.Fatalf("Manifest.Outputs len = %d, want %d: %+v", len(gotOutputs), len(wantSlots), gotOutputs)
			}
			if len(gotArtifacts) != len(wantSlots) {
				t.Fatalf("Terminal.Artifacts len = %d, want %d: %+v", len(gotArtifacts), len(wantSlots), gotArtifacts)
			}
			for i, wantSlot := range wantSlots {
				if gotOutputs[i].Name != wantSlot || gotOutputs[i].Ref.Digest != wantDigests[i] {
					t.Fatalf("Manifest.Outputs[%d] = (%q, %q), want (%q, %q)", i, gotOutputs[i].Name, gotOutputs[i].Ref.Digest, wantSlot, wantDigests[i])
				}
				if gotArtifacts[i].Slot != wantSlot || gotArtifacts[i].Digest != wantDigests[i] {
					t.Fatalf("Terminal.Artifacts[%d] = (%q, %q), want (%q, %q)", i, gotArtifacts[i].Slot, gotArtifacts[i].Digest, wantSlot, wantDigests[i])
				}
				if i > 0 {
					if gotOutputs[i-1].Name >= gotOutputs[i].Name {
						t.Fatalf("Manifest.Outputs not strictly sorted: %q >= %q", gotOutputs[i-1].Name, gotOutputs[i].Name)
					}
					if gotArtifacts[i-1].Slot >= gotArtifacts[i].Slot {
						t.Fatalf("Terminal.Artifacts not strictly sorted: %q >= %q", gotArtifacts[i-1].Slot, gotArtifacts[i].Slot)
					}
				}
			}
		})
	}
}

type resolveRecoveryArtifacts struct{}

func (resolveRecoveryArtifacts) GetByDigest(string) ([]byte, error) {
	return nil, errors.New("unused")
}

func TestRecoverResolveReceiptChecksIntentMatch(t *testing.T) {
	adapter, req, recorder, _ := resolveFixture(t, "accept")
	committed, err := adapter.CommitResolve(req)
	if err != nil {
		t.Fatal(err)
	}
	protocols := adapter.Protocols.(*nex.ProtocolV3Store)
	coordination := adapter.Coordination.(resolveTraceCoordination).ResolveCoordination.(*nex.CoordinationStore)
	claims := resolveClaimReader{recorder}

	recovered, err := RecoverResolveReceipt(protocols, coordination, resolveRecoveryArtifacts{}, claims, req, nil)
	if err != nil {
		t.Fatalf("RecoverResolveReceipt(matching) failed: %v", err)
	}
	if recovered.FinalHead != committed.FinalHead || recovered.Result.Outcome != nex.TaskAccepted {
		t.Fatalf("recovered receipt mismatch: got=%+v want head=%q", recovered, committed.FinalHead)
	}

	mismatchedReason := req
	mismatchedReason.Reason = "a different signed resolution"
	if _, err := RecoverResolveReceipt(protocols, coordination, resolveRecoveryArtifacts{}, claims, mismatchedReason, nil); err == nil {
		t.Fatal("RecoverResolveReceipt accepted mismatched Reason")
	}

	mismatchedOutcome := req
	mismatchedOutcome.Outcome = "reject"
	mismatchedOutcome.Disposition = "retry"
	if _, err := RecoverResolveReceipt(protocols, coordination, resolveRecoveryArtifacts{}, claims, mismatchedOutcome, nil); err == nil {
		t.Fatal("RecoverResolveReceipt accepted mismatched Outcome")
	}

	mismatchedIncomplete := req
	mismatchedIncomplete.CloseIncomplete = true
	if _, err := RecoverResolveReceipt(protocols, coordination, resolveRecoveryArtifacts{}, claims, mismatchedIncomplete, nil); err == nil {
		t.Fatal("RecoverResolveReceipt accepted mismatched CloseIncomplete")
	}
}
