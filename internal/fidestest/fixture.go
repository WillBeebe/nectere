// Package fidestest creates signed Nexum inputs for standing tests.
package fidestest

import (
	"fmt"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

type actor struct {
	key nex.Identity
	pub nex.Public
}

func newActor(t testing.TB) actor {
	t.Helper()
	key, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := key.Public()
	if err != nil {
		t.Fatal(err)
	}
	return actor{key, pub}
}

// Fixture shares the same participants and task across attempts.
type Fixture struct {
	owner, worker, witness actor
}

func New(t testing.TB) *Fixture {
	t.Helper()
	return &Fixture{newActor(t), newActor(t), newActor(t)}
}

// Plan returns the signed, single-task plan for every handoff in this fixture.
func (f *Fixture) Plan(t testing.TB) nex.GoalPlan {
	t.Helper()
	goal := nex.GoalSpec{Nonce: "goal", Purpose: "Sample build", ConstraintsHash: nex.Hash("constraints"),
		CompletionPolicyHash: nex.Hash("completion"), Planners: []nex.Public{f.owner.pub}}
	task := nex.TaskSpec{
		GoalID: goal.ID(), Nonce: "task", Purpose: "Review the sample build", Scope: "sample",
		SpecificationHash: nex.Hash("spec"), AcceptanceHash: nex.Hash("criteria"), FailurePolicyHash: nex.Hash("failure"),
		Authority: f.owner.pub, Outputs: []string{"build"}, FailureOutputs: []string{"partial"},
	}
	rev := nex.PlanRevision{GoalID: task.GoalID, Head: task.GoalID, Planner: f.owner.pub.ID(), RequestID: "plan", Tasks: []nex.TaskSpec{task}}
	signed := nex.SignedPlanRevision{Revision: rev, Signature: nex.Sign(f.owner.key, nex.PlanSignatureDomain, rev)}
	plan := nex.GoalPlan{Spec: goal, Head: signed.Head(), Revisions: []nex.SignedPlanRevision{signed}}
	if err := nex.VerifyGoalPlan(plan, task.GoalID, plan.Head); err != nil {
		t.Fatal(err)
	}
	return plan
}

// Handoff makes one independently verifiable V3 attempt. An incomplete attempt
// closes before reporting unless the test asks for a dissenting review.
func (f *Fixture) Handoff(t testing.TB, generation uint64, outcome nex.TaskOutcome, dissent bool) nex.TaskHandoffV3 {
	t.Helper()
	return BuildV3Handoff(t, f.owner.key, f.worker.key, f.witness.key, f.Plan(t).Revisions[0].Revision.Tasks[0], generation, outcome, dissent)
}

// BuildV3Handoff constructs and signs a native V3 TaskHandoffV3 for the supplied keys and task.
func BuildV3Handoff(t testing.TB, ownerKey, workerKey, witnessKey nex.Identity, task nex.TaskSpec, generation uint64, outcome nex.TaskOutcome, dissent bool) nex.TaskHandoffV3 {
	t.Helper()
	ownerPub, err := ownerKey.Public()
	if err != nil {
		t.Fatal(err)
	}
	workerPub, err := workerKey.Public()
	if err != nil {
		t.Fatal(err)
	}
	witnessPub, err := witnessKey.Public()
	if err != nil {
		t.Fatal(err)
	}
	protocolID := nex.Hash(struct {
		TaskID     string `json:"task_id"`
		Generation uint64 `json:"generation"`
		Authority  string `json:"authority"`
		Worker     string `json:"worker"`
		Witness    string `json:"witness"`
		Outcome    string `json:"outcome"`
		Dissent    bool   `json:"dissent"`
	}{
		TaskID: task.ID(), Generation: generation, Authority: ownerPub.ID(),
		Worker: workerPub.ID(), Witness: witnessPub.ID(), Outcome: string(outcome), Dissent: dissent,
	})
	quorum := func() *nex.WitnessQuorum {
		return &nex.WitnessQuorum{RequiredM: 1, TotalN: 1, RequiredFamilies: 1}
	}
	var stages []nex.StageSpec
	var transitions []nex.TransitionRule
	if outcome == nex.TaskAccepted && dissent {
		stages = []nex.StageSpec{
			{
				ID: "initial", Name: "Initial attempt", Kind: nex.StageKindWork, Entry: true,
				AllowedWorkers: []string{workerPub.ID()}, AllowedWitnesses: []string{witnessPub.ID()}, AllowedDeciders: []string{ownerPub.ID()},
				Quorum: quorum(),
			},
			{
				ID: "execute", Name: "Accepted rework", Kind: nex.StageKindWork, Terminal: true,
				AllowedWorkers: []string{workerPub.ID()}, AllowedWitnesses: []string{witnessPub.ID()}, AllowedDeciders: []string{ownerPub.ID()},
				Quorum: quorum(),
			},
		}
		transitions = []nex.TransitionRule{{From: "initial", To: "execute", Condition: nex.TransitionOnRejected, Label: "rework"}}
	} else {
		stages = []nex.StageSpec{
			{
				ID: "execute", Name: "Execute work", Kind: nex.StageKindWork, Entry: true, Terminal: true,
				AllowedWorkers: []string{workerPub.ID()}, AllowedWitnesses: []string{witnessPub.ID()}, AllowedDeciders: []string{ownerPub.ID()},
				Quorum: quorum(),
			},
		}
	}
	spec := nex.ProtocolSpecV3{
		Version:      nex.ProtocolVersionV3,
		ProtocolID:   protocolID,
		Nonce:        fmt.Sprintf("attempt-%d", generation),
		Purpose:      task.Purpose,
		Participants: []nex.Public{ownerPub, workerPub, witnessPub},
		Stages:       stages,
		Transitions:  transitions,
		ReviewPolicy: nex.GradedReviewPolicy{BlockOnCritical: true, MaxAllowedMajor: 0, MinAverageScore: 0.75},
	}
	specDigest, err := spec.Digest()
	if err != nil {
		t.Fatal(err)
	}
	runStage := func(stageID string, approve bool, submittedAt int64) (nex.StageExecution, string) {
		t.Helper()
		report, err := nex.SignStageReport(workerKey, nex.StageReport{
			ProtocolID: protocolID, SpecDigest: specDigest, StageID: stageID, WorkerID: workerPub.ID(),
			ModelFamily: "anthropic", Digest: nex.Hash("payload/" + stageID + "/" + fmt.Sprint(generation)),
			Summary: "sample build", SubmittedAt: submittedAt,
		})
		if err != nil {
			t.Fatal(err)
		}
		challenge, err := nex.ComputeReviewChallengeDigest(spec, stageID, report.Digest)
		if err != nil {
			t.Fatal(err)
		}
		sev, score, status := nex.SeverityAdvisory, 0.95, nex.QuorumAccepted
		if !approve {
			sev, score, status = nex.SeverityBlocking, 0.15, nex.QuorumRejected
		}
		rev, err := nex.SignGradedReview(witnessKey, nex.GradedReview{
			ProtocolID: protocolID, StageID: stageID, TargetDigest: report.Digest, ReviewerID: witnessPub.ID(),
			ModelFamily: "google", Severity: sev, Approve: approve, Score: score,
			Assessment: "sample review", ChallengeDigest: challenge,
		})
		if err != nil {
			t.Fatal(err)
		}
		return nex.StageExecution{StageID: stageID, Report: &report, Reviews: []nex.GradedReview{rev}, Status: status}, report.Digest
	}

	transcript := nex.ProtocolV3Transcript{ProtocolID: protocolID}
	selectedStage, selectedReportDigest := "", ""
	if outcome == nex.TaskAccepted && dissent {
		st1, _ := runStage("initial", false, 1700000010)
		tr, err := nex.SignStageTransition(ownerKey, nex.StageTransitionRecord{
			ProtocolID: protocolID, SpecDigest: specDigest, FromStage: "initial", ToStage: "execute",
			Condition: nex.TransitionOnRejected, DeciderID: ownerPub.ID(), Timestamp: 1700000015,
		})
		if err != nil {
			t.Fatal(err)
		}
		st2, rep2Digest := runStage("execute", true, 1700000020)
		transcript.Stages = []nex.StageExecution{st1, st2}
		transcript.Transitions = []nex.StageTransitionRecord{tr}
		selectedStage, selectedReportDigest = "execute", rep2Digest
	} else if outcome != nex.TaskIncomplete || dissent {
		approve := !dissent
		st, repDigest := runStage("execute", approve, 1700000010)
		transcript.Stages = []nex.StageExecution{st}
		selectedStage, selectedReportDigest = "execute", repDigest
	}
	trDigest, err := nex.ComputeProtocolV3TranscriptDigest(spec, transcript)
	if err != nil {
		t.Fatal(err)
	}

	claim, err := nex.SignTaskClaimV3(ownerKey, nex.TaskClaimV3{
		GoalID: task.GoalID, TaskID: task.ID(), AuthorityID: ownerPub.ID(), WorkerID: workerPub.ID(),
		RequestID: fmt.Sprintf("claim-%d", generation), ProtocolID: protocolID, SpecDigest: specDigest,
		ExpectedGeneration: generation - 1, Generation: generation, LeaseUntilHeight: 41,
	})
	if err != nil {
		t.Fatal(err)
	}

	ref := nex.ArtifactRef{Digest: nex.Hash("data"), Size: 6, MediaType: "text/plain"}
	tb := nex.TaskTerminalBindingV3{
		GoalID: task.GoalID, TaskID: task.ID(), AuthorityID: ownerPub.ID(), WorkerID: workerPub.ID(),
		ProtocolID: protocolID, SpecDigest: specDigest, TranscriptDigest: trDigest,
		Generation: generation, FinalizedAtHeight: 8, SelectedStageID: selectedStage, SelectedReportDigest: selectedReportDigest,
		Outcome: outcome, ReasonHash: nex.Hash(string(outcome)),
	}
	if outcome == nex.TaskIncomplete {
		tb.FinalizedAtHeight = 40
		tb.ProtocolPhase = "incomplete"
		tb.ResolutionOutcome = "incomplete"
		if dissent {
			tb.WorkOutcome = nex.WorkAttempted
		} else {
			tb.WorkOutcome = nex.WorkUnreported
		}
	} else {
		slot, resolution, workOut, disp := "build", "accept", nex.WorkCompleted, nex.DispositionContinue
		if outcome == nex.TaskRejected {
			slot, resolution, workOut, disp = "partial", "reject", nex.WorkRejected, nex.DispositionRetry
		}
		tb.ProtocolPhase = "complete"
		tb.ResolutionOutcome = resolution
		tb.WorkOutcome = workOut
		tb.Disposition = disp
		tb.Manifest = &nex.EvidenceManifest{MethodHash: nex.Hash("method"), Outputs: []nex.NamedArtifact{{Name: slot, Ref: ref}}}
		tb.Artifacts = []nex.TaskArtifact{{Slot: slot, Digest: ref.Digest}}
	}
	terminal, err := nex.SignTaskTerminalBindingV3(ownerKey, tb)
	if err != nil {
		t.Fatal(err)
	}
	h, err := nex.BuildTaskHandoffV3(task, claim, spec, transcript, terminal, nil, nex.TrustedSoDContextV3{})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// Appeal builds a split decision, a deadlock or an expired appeal.
func Appeal(t testing.TB, h nex.TaskHandoffV3, verdict string) (nex.AppealCase, nex.AppealProof, string) {
	t.Helper()
	minority := nex.AppealUphold
	if verdict == minority {
		minority = nex.AppealReject
	}
	votes := []string{verdict, verdict, minority}
	switch verdict {
	case "deadlocked":
		votes = []string{nex.AppealUphold, nex.AppealReject}
	case "expired":
		votes = []string{nex.AppealUphold}
	}
	resolver := newActor(t)
	c := nex.AppealCase{
		Nonce: "case", Dispute: "Check the result", TaskID: h.Task.ID(), ResultHash: nex.Hash(h.Result),
		Resolver: resolver.pub, Rules: nex.AppealRules{Quorum: uint64(len(votes))}, VoteCloseAt: 10, ResolveByAt: 20,
	}
	panel := make([]actor, len(votes))
	for i := range panel {
		panel[i] = newActor(t)
		c.Panel = append(c.Panel, nex.AppealReviewer{Identity: panel[i].pub})
	}
	spec, err := nex.BuildAppealAccordSpec(c, h)
	if err != nil {
		t.Fatal(err)
	}
	a, err := nex.NewPublicAccordV3(spec)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.AttestEvidence(resolver.key, nex.AttestPayload{EvidenceID: nex.AppealHandoffEvidence, HandoffV3: &h}, 1); err != nil {
		t.Fatal(err)
	}
	reasons := make(map[string]string)
	for i, vote := range votes {
		id := panel[i].pub.ID()
		reasons[id] = "Vote for " + vote
		ballot, err := nex.SignPublicAccordV3Ballot(panel[i].key, spec, a.ProposalStateDigest(), 1, map[string]nex.BallotPosition{vote: nex.BallotApprove}, nex.AppealRationaleHash(reasons[id]), int64(i+2))
		if err != nil {
			t.Fatal(err)
		}
		if err := a.CastBallot(ballot); err != nil {
			t.Fatal(err)
		}
	}
	if verdict == "expired" {
		if _, err := a.Expire(resolver.key, nex.Hash("deadline"), c.ResolveByAt); err != nil {
			t.Fatal(err)
		}
	} else {
		if _, err := a.Resolve(resolver.key, nex.Hash("decided"), c.VoteCloseAt); err != nil {
			t.Fatal(err)
		}
	}
	bundle := a.Bundle()
	return c, nex.AppealProof{Accord: bundle, Rationales: reasons}, bundle.Outcome.Head
}

// WorkerKey returns the generated test key for optional publication tests.
func (f *Fixture) WorkerKey() nex.Identity { return f.worker.key }

// WitnessKey supports tests that try to link the worker to its own reviewer.
func (f *Fixture) WitnessKey() nex.Identity { return f.witness.key }
