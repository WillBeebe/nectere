package fides_test

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nectere/v2/internal/fidestest"
	"github.com/WillBeebe/nexum/v3/nex"
)

func batch(handoffs ...nex.TaskHandoffV3) (fides.Pins, fides.Receipts) {
	pins := fides.Pins{SubjectID: handoffs[0].Claim.WorkerID}
	for _, h := range handoffs {
		pins.Handoffs = append(pins.Handoffs, fides.HandoffPin{TaskID: h.Task.ID(), ResultHash: nex.Hash(h.Result)})
	}
	return pins, fides.Receipts{Handoffs: handoffs}
}

func compute(t *testing.T, p fides.Pins, r fides.Receipts) fides.Standing {
	t.Helper()
	s, err := fides.ComputeStanding(p, r)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func reject(t *testing.T, p fides.Pins, r fides.Receipts) {
	t.Helper()
	if s, err := fides.ComputeStanding(p, r); err == nil || !reflect.DeepEqual(s, fides.Standing{}) {
		t.Fatalf("expected failure with no standing, got %+v, %v", s, err)
	}
}

func TestAttemptHistory(t *testing.T) {
	f := fidestest.New(t)
	first := f.Handoff(t, 1, nex.TaskRejected, true)
	second := f.Handoff(t, 2, nex.TaskIncomplete, false)
	last := f.Handoff(t, 3, nex.TaskAccepted, true)
	other := fidestest.New(t).Handoff(t, 1, nex.TaskAccepted, true)
	p, r := batch(first, second, last, other)
	s := compute(t, p, r)
	if s.Schema != fides.Schema || s.SubjectID != first.Claim.WorkerID || s.Coverage != fides.Selected ||
		s.Accepted != 1 || s.Rejected != 1 || s.Incomplete != 1 || s.WithDissent != 2 || s.Disputed != 0 ||
		!slices.Equal(s.AuthorityIDs, []string{first.Task.Authority.ID()}) ||
		!slices.Equal(s.WitnessIDs, []string{first.Transcript.Stages[0].Reviews[0].ReviewerID}) ||
		!slices.Equal(s.WitnessFamilies, []string{"google"}) ||
		!slices.Equal(s.EvidenceMethods, []string{nex.Hash("method")}) || len(s.ReceiptSetRoot) != 64 {
		t.Fatalf("unexpected standing: %+v", s)
	}
	slices.Reverse(r.Handoffs)
	if err := fides.VerifyStanding(s, p, r); err != nil {
		t.Fatal(err)
	}
	slices.Reverse(p.Handoffs)
	if got := compute(t, p, r); !reflect.DeepEqual(got, s) {
		t.Fatal("order changed standing")
	}
	p, r = batch(first, second)
	if s := compute(t, p, r); s.Accepted != 0 || len(s.EvidenceMethods) != 0 {
		t.Fatal("credited a completed report that was rejected")
	}
	p, r = batch(second)
	if s := compute(t, p, r); len(s.WitnessIDs) != 0 || len(s.WitnessFamilies) != 0 {
		t.Fatal("counted an assigned witness who never reviewed")
	}
}

func TestGoalCoverage(t *testing.T) {
	f := fidestest.New(t)
	plan := f.Plan(t)
	goal := &fides.GoalPin{GoalID: plan.Spec.ID(), PlanHead: plan.Head}
	prior := f.Handoff(t, 1, nex.TaskRejected, true)
	last := f.Handoff(t, 2, nex.TaskAccepted, false)

	p, r := batch(last)
	selected := compute(t, p, r)
	if selected.Coverage != fides.Selected || selected.Rejected != 0 {
		t.Fatal("unexpected selected scope")
	}
	p.Goal = goal
	reject(t, p, r) // Missing plan.
	r.Plan = &plan
	reject(t, p, r) // Generation gap, even with a valid plan and result.
	p, r = batch(prior, last)
	if err := fides.VerifyStanding(selected, p, r); err == nil {
		t.Fatal("accepted selective disclosure against full pins")
	}
	both := compute(t, p, r)
	p.Goal, r.Plan = goal, &plan
	s := compute(t, p, r)
	if s.Coverage != fides.GoalScoped || *s.Goal != *goal || s.ReceiptSetRoot == both.ReceiptSetRoot {
		t.Fatal("plan scope omitted from commitment")
	}
	if err := fides.VerifyStanding(both, p, r); err == nil {
		t.Fatal("accepted altered coverage")
	}
	foreign := fidestest.New(t).Handoff(t, 1, nex.TaskIncomplete, false)
	mixed, extra := batch(prior, last, foreign)
	mixed.Goal, extra.Plan = goal, &plan
	reject(t, mixed, extra)
	bad, only := batch(foreign)
	bad.Goal, only.Plan = goal, &plan
	reject(t, bad, only)
	goal.PlanHead = nex.Hash("another revision")
	reject(t, p, r)
	if s.Goal.PlanHead != plan.Head {
		t.Fatal("standing aliases inputs")
	}
}

func TestBadReceipts(t *testing.T) {
	f := fidestest.New(t)
	h := f.Handoff(t, 1, nex.TaskAccepted, false)
	reject(t, fides.Pins{}, fides.Receipts{})
	for _, pair := range [][]nex.TaskHandoffV3{
		{h, h}, // replay
		{h, f.Handoff(t, 1, nex.TaskRejected, false)}, // competing results
		{f.Handoff(t, 2, nex.TaskRejected, false), h}, // after acceptance
		{h, f.Handoff(t, 2, nex.TaskAccepted, false)},
	} {
		p, r := batch(pair...)
		reject(t, p, r)
	}
	p, r := batch(h)
	p.SubjectID = h.Task.Authority.ID()
	reject(t, p, r)
	p, r = batch(h)
	p.Handoffs[0].ResultHash = nex.Hash("wrong pin")
	reject(t, p, r)
	p, r = batch(h)
	p.Handoffs[0].TaskID = nex.Hash("wrong task")
	reject(t, p, r)
	p, r = batch(h)
	for i := range h.Transcript.Stages {
		for j := range h.Transcript.Stages[i].Reviews {
			h.Transcript.Stages[i].Reviews[j].Approve = false
		}
	}
	reject(t, p, r) // result pin still matches, signature does not
}

func TestAppeals(t *testing.T) {
	h := fidestest.New(t).Handoff(t, 1, nex.TaskAccepted, false)
	p, r := batch(h)
	original := compute(t, p, r)
	for _, verdict := range []string{nex.AppealRemand, nex.AppealUphold, nex.AppealReject, "expired", "deadlocked"} {
		c, proof, head := fidestest.Appeal(t, h, verdict)
		p.Appeals = append(p.Appeals, fides.AppealPin{Case: c, Head: head})
		r.Appeals = append(r.Appeals, proof)
	}
	s := compute(t, p, r)
	if s.Accepted != 1 || s.Disputed != 1 || s.WithDissent != 0 || s.AppealsWithDissent != 3 ||
		s.AppealsRemanded != 1 || s.AppealsUpheld != 1 || s.AppealsRejected != 1 ||
		s.AppealsExpired != 1 || s.AppealsDeadlocked != 1 || s.ReceiptSetRoot == original.ReceiptSetRoot {
		t.Fatalf("appeals: %+v", s)
	}
	data, err := json.Marshal(s)
	if err != nil || strings.Contains(string(data), "Vote for") || strings.Contains(string(data), "Sample") {
		t.Fatal("private text in standing or encoding error")
	}
	slices.Reverse(r.Appeals)
	if err := fides.VerifyStanding(s, p, r); err != nil {
		t.Fatal(err)
	}
	reject(t, p, fides.Receipts{Handoffs: r.Handoffs}) // omitted pinned appeals
	duplicate := p
	duplicate.Appeals = slices.Clone(p.Appeals)
	duplicate.Appeals[1] = duplicate.Appeals[0]
	reject(t, duplicate, r)
	unrelated, proofs := batch(fidestest.New(t).Handoff(t, 1, nex.TaskAccepted, false))
	unrelated.Appeals, proofs.Appeals = p.Appeals, r.Appeals
	reject(t, unrelated, proofs)
	p.Appeals[0].Head = nex.Hash("wrong head")
	reject(t, p, r)
	p.Appeals = p.Appeals[1:]
	r.Appeals = r.Appeals[:len(r.Appeals)-1]
	for voter := range r.Appeals[0].Rationales {
		r.Appeals[0].Rationales[voter] = "changed"
	}
	reject(t, p, r)
}

func TestPublication(t *testing.T) {
	f := fidestest.New(t)
	h := f.Handoff(t, 1, nex.TaskAccepted, false)
	p, r := batch(h)
	s := compute(t, p, r)
	at := time.Unix(1700000000, 0)
	if _, err := fides.SignStanding(s, fidestest.New(t).WorkerKey(), at); err == nil {
		t.Fatal("signed with another worker's key")
	}
	signed, err := fides.SignStanding(s, f.WorkerKey(), at)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(signed)
	if err != nil || strings.Contains(string(data), "private") {
		t.Fatal("private key in publication or encoding error")
	}
	var pub fides.Publication
	if err := json.Unmarshal(data, &pub); err != nil {
		t.Fatal(err)
	}
	if err := fides.VerifyPublication(pub, p, r); err != nil {
		t.Fatal(err)
	}
	pub.PublishedAt++
	if err := fides.VerifyPublication(pub, p, r); err == nil {
		t.Fatal("accepted modified publication date")
	}
	s.Accepted++
	fake, err := fides.SignStanding(s, f.WorkerKey(), at)
	if err != nil {
		t.Fatal(err)
	}
	if err := fides.VerifyPublication(fake, p, r); err == nil {
		t.Fatal("accepted signed but inflated standing")
	}
}

func TestPerStageReviewPolicyOverrideDissent(t *testing.T) {
	buildCase := func(specBlockCrit, stageBlockCrit bool) nex.TaskHandoffV3 {
		t.Helper()
		newActor := func() (nex.Identity, nex.Public) {
			k, err := nex.NewIdentity()
			if err != nil {
				t.Fatal(err)
			}
			pub, err := k.Public()
			if err != nil {
				t.Fatal(err)
			}
			return k, pub
		}
		ownerKey, ownerPub := newActor()
		workerKey, workerPub := newActor()
		witnessKey, witnessPub := newActor()

		goal := nex.GoalSpec{
			Nonce: "goal", Purpose: "Stage policy override check",
			ConstraintsHash: nex.Hash("c"), CompletionPolicyHash: nex.Hash("cp"),
			Planners: []nex.Public{ownerPub},
		}
		task := nex.TaskSpec{
			GoalID: goal.ID(), Nonce: "task", Purpose: "Verify per-stage ReviewPolicy override", Scope: "sample",
			SpecificationHash: nex.Hash("spec"), AcceptanceHash: nex.Hash("criteria"), FailurePolicyHash: nex.Hash("failure"),
			Authority: ownerPub, Outputs: []string{"build"}, FailureOutputs: []string{"partial"},
		}
		protocolID := nex.Hash(struct {
			SpecBlockCrit  bool
			StageBlockCrit bool
			TaskID         string
		}{specBlockCrit, stageBlockCrit, task.ID()})
		spec := nex.ProtocolSpecV3{
			Version:      nex.ProtocolVersionV3,
			ProtocolID:   protocolID,
			Nonce:        "attempt-1",
			Purpose:      task.Purpose,
			Participants: []nex.Public{ownerPub, workerPub, witnessPub},
			Stages: []nex.StageSpec{{
				ID: "execute", Name: "Execute work", Kind: nex.StageKindWork, Entry: true, Terminal: true,
				AllowedWorkers: []string{workerPub.ID()}, AllowedWitnesses: []string{witnessPub.ID()}, AllowedDeciders: []string{ownerPub.ID()},
				Quorum:       &nex.WitnessQuorum{RequiredM: 1, TotalN: 1, RequiredFamilies: 1},
				ReviewPolicy: &nex.GradedReviewPolicy{BlockOnCritical: stageBlockCrit, MinAverageScore: 0.5},
			}},
			ReviewPolicy: nex.GradedReviewPolicy{BlockOnCritical: specBlockCrit, MinAverageScore: 0.5},
		}
		specDigest, err := spec.Digest()
		if err != nil {
			t.Fatal(err)
		}
		report, err := nex.SignStageReport(workerKey, nex.StageReport{
			ProtocolID: protocolID, SpecDigest: specDigest, StageID: "execute", WorkerID: workerPub.ID(),
			ModelFamily: "anthropic", Digest: nex.Hash("payload"), Summary: "done", SubmittedAt: 1700000010,
		})
		if err != nil {
			t.Fatal(err)
		}
		challenge, err := nex.ComputeReviewChallengeDigest(spec, "execute", report.Digest)
		if err != nil {
			t.Fatal(err)
		}
		status := nex.QuorumAccepted
		outcome, slot, resOut, workOut, disp := nex.TaskAccepted, "build", "accept", nex.WorkCompleted, nex.DispositionContinue
		if stageBlockCrit {
			status = nex.QuorumRejected
			outcome, slot, resOut, workOut, disp = nex.TaskRejected, "partial", "reject", nex.WorkRejected, nex.DispositionRetry
		}
		rev, err := nex.SignGradedReview(witnessKey, nex.GradedReview{
			ProtocolID: protocolID, StageID: "execute", TargetDigest: report.Digest, ReviewerID: witnessPub.ID(),
			ModelFamily: "google", Severity: nex.SeverityCritical, Approve: true, Score: 0.9,
			Assessment: "critical observation with stage override", ChallengeDigest: challenge,
		})
		if err != nil {
			t.Fatal(err)
		}
		transcript := nex.ProtocolV3Transcript{
			ProtocolID: protocolID,
			Stages:     []nex.StageExecution{{StageID: "execute", Report: &report, Reviews: []nex.GradedReview{rev}, Status: status}},
		}
		trDigest, err := nex.ComputeProtocolV3TranscriptDigest(spec, transcript)
		if err != nil {
			t.Fatal(err)
		}
		claim, err := nex.SignTaskClaimV3(ownerKey, nex.TaskClaimV3{
			GoalID: task.GoalID, TaskID: task.ID(), AuthorityID: ownerPub.ID(), WorkerID: workerPub.ID(),
			RequestID: "claim-1", ProtocolID: protocolID, SpecDigest: specDigest,
			ExpectedGeneration: 0, Generation: 1, LeaseUntilHeight: 41,
		})
		if err != nil {
			t.Fatal(err)
		}
		ref := nex.ArtifactRef{Digest: nex.Hash("data"), Size: 4, MediaType: "text/plain"}
		terminal, err := nex.SignTaskTerminalBindingV3(ownerKey, nex.TaskTerminalBindingV3{
			GoalID: task.GoalID, TaskID: task.ID(), AuthorityID: ownerPub.ID(), WorkerID: workerPub.ID(),
			ProtocolID: protocolID, SpecDigest: specDigest, TranscriptDigest: trDigest,
			Generation: 1, FinalizedAtHeight: 8, SelectedStageID: "execute", SelectedReportDigest: report.Digest,
			Outcome: outcome, ProtocolPhase: "complete", ResolutionOutcome: resOut, WorkOutcome: workOut,
			Disposition: disp, ReasonHash: nex.Hash(string(outcome)),
			Manifest:  &nex.EvidenceManifest{MethodHash: nex.Hash("method"), Outputs: []nex.NamedArtifact{{Name: slot, Ref: ref}}},
			Artifacts: []nex.TaskArtifact{{Slot: slot, Digest: ref.Digest}},
		})
		if err != nil {
			t.Fatal(err)
		}
		h, err := nex.BuildTaskHandoffV3(task, claim, spec, transcript, terminal, nil, nex.TrustedSoDContextV3{})
		if err != nil {
			t.Fatal(err)
		}
		return h
	}

	// Stage override BlockOnCritical=false takes precedence over Spec.ReviewPolicy.BlockOnCritical=true.
	nonBlocking := buildCase(true, false)
	p, r := batch(nonBlocking)
	s := compute(t, p, r)
	if s.Accepted != 1 || s.WithDissent != 0 {
		t.Fatalf("stage override BlockOnCritical=false got Accepted=%d WithDissent=%d, want Accepted=1 WithDissent=0", s.Accepted, s.WithDissent)
	}

	// Opposite override: Stage.ReviewPolicy.BlockOnCritical=true overrides Spec.ReviewPolicy.BlockOnCritical=false.
	blocking := buildCase(false, true)
	p2, r2 := batch(blocking)
	s2 := compute(t, p2, r2)
	if s2.Rejected != 1 || s2.WithDissent != 1 {
		t.Fatalf("stage override BlockOnCritical=true got Rejected=%d WithDissent=%d, want Rejected=1 WithDissent=1", s2.Rejected, s2.WithDissent)
	}

	// ObserveVerifiedHandoff must match per-stage ReviewPolicy override dissent semantics identically.
	obsNonBlock, err := fides.ObserveVerifiedHandoff(nonBlocking, p.Handoffs[0])
	if err != nil {
		t.Fatalf("ObserveVerifiedHandoff(nonBlocking): %v", err)
	}
	if obsNonBlock.Outcome != nex.TaskAccepted || obsNonBlock.WithDissent {
		t.Fatalf("ObserveVerifiedHandoff(nonBlocking) = %+v, want Accepted without dissent", obsNonBlock)
	}
	obsBlock, err := fides.ObserveVerifiedHandoff(blocking, p2.Handoffs[0])
	if err != nil {
		t.Fatalf("ObserveVerifiedHandoff(blocking): %v", err)
	}
	if obsBlock.Outcome != nex.TaskRejected || !obsBlock.WithDissent {
		t.Fatalf("ObserveVerifiedHandoff(blocking) = %+v, want Rejected with dissent", obsBlock)
	}
}

func TestObserveVerifiedHandoff(t *testing.T) {
	f := fidestest.New(t)
	rej := f.Handoff(t, 1, nex.TaskRejected, true)
	inc := f.Handoff(t, 2, nex.TaskIncomplete, false)
	acc := f.Handoff(t, 3, nex.TaskAccepted, true)

	accPin := fides.HandoffPin{TaskID: acc.Task.ID(), ResultHash: nex.Hash(acc.Result)}
	obsAcc, err := fides.ObserveVerifiedHandoff(acc, accPin)
	if err != nil {
		t.Fatalf("ObserveVerifiedHandoff(acc): %v", err)
	}
	if obsAcc.TaskID != accPin.TaskID || obsAcc.ResultHash != accPin.ResultHash || obsAcc.Generation != 3 ||
		obsAcc.WorkerID != acc.Claim.WorkerID || obsAcc.AuthorityID != acc.Task.Authority.ID() ||
		obsAcc.Outcome != nex.TaskAccepted || obsAcc.Breach || !obsAcc.WithDissent ||
		obsAcc.EvidenceMethod != nex.Hash("method") ||
		!slices.Equal(obsAcc.WitnessFamilies, []string{"google"}) || len(obsAcc.WitnessIDs) != 1 {
		t.Fatalf("unexpected accepted observation: %+v", obsAcc)
	}

	rejPin := fides.HandoffPin{TaskID: rej.Task.ID(), ResultHash: nex.Hash(rej.Result)}
	obsRej, err := fides.ObserveVerifiedHandoff(rej, rejPin)
	if err != nil {
		t.Fatalf("ObserveVerifiedHandoff(rej): %v", err)
	}
	if obsRej.Outcome != nex.TaskRejected || !obsRej.WithDissent || obsRej.EvidenceMethod != "" {
		t.Fatalf("unexpected rejected observation: %+v", obsRej)
	}

	incPin := fides.HandoffPin{TaskID: inc.Task.ID(), ResultHash: nex.Hash(inc.Result)}
	obsInc, err := fides.ObserveVerifiedHandoff(inc, incPin)
	if err != nil {
		t.Fatalf("ObserveVerifiedHandoff(inc): %v", err)
	}
	if obsInc.Outcome != nex.TaskIncomplete || obsInc.WithDissent || len(obsInc.WitnessIDs) != 0 || len(obsInc.WitnessFamilies) != 0 {
		t.Fatalf("unexpected incomplete observation: %+v", obsInc)
	}

	// Ensure private text never leaks into serialized observation.
	encoded, err := json.Marshal(obsAcc)
	if err != nil || strings.Contains(string(encoded), "Sample") {
		t.Fatalf("unexpected encoded observation: %s (%v)", string(encoded), err)
	}

	// Fail-closed negative cases: empty pin, mismatched task/result pin, tampered review.
	for name, tc := range map[string]struct {
		h   nex.TaskHandoffV3
		pin fides.HandoffPin
	}{
		"empty_pin":      {acc, fides.HandoffPin{}},
		"missing_result": {acc, fides.HandoffPin{TaskID: accPin.TaskID}},
		"wrong_task_id":  {acc, fides.HandoffPin{TaskID: nex.Hash("other"), ResultHash: accPin.ResultHash}},
		"wrong_res_hash": {acc, fides.HandoffPin{TaskID: accPin.TaskID, ResultHash: nex.Hash("other")}},
	} {
		if obs, err := fides.ObserveVerifiedHandoff(tc.h, tc.pin); err == nil || !reflect.DeepEqual(obs, fides.HandoffObservation{}) {
			t.Fatalf("%s: expected fail-closed zero observation, got %+v err=%v", name, obs, err)
		}
	}

	tampered := acc
	tampered.Transcript.Stages = slices.Clone(acc.Transcript.Stages)
	tampered.Transcript.Stages[0].Reviews = slices.Clone(acc.Transcript.Stages[0].Reviews)
	tampered.Transcript.Stages[0].Reviews[0].Approve = !tampered.Transcript.Stages[0].Reviews[0].Approve
	if obs, err := fides.ObserveVerifiedHandoff(tampered, accPin); err == nil || !reflect.DeepEqual(obs, fides.HandoffObservation{}) {
		t.Fatalf("tampered handoff unexpectedly accepted: %+v err=%v", obs, err)
	}
}
