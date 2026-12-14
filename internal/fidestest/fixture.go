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

// Handoff makes one independently verifiable attempt. An incomplete attempt
// closes before reporting unless the test asks for a dissenting review.
func (f *Fixture) Handoff(t testing.TB, generation uint64, outcome nex.TaskOutcome, dissent bool) nex.TaskHandoff {
	t.Helper()
	task := f.Plan(t).Revisions[0].Revision.Tasks[0]
	grant := func(role string, a actor, permissions ...nex.ProtocolPermission) nex.RoleGrant {
		return nex.RoleGrant{ID: role, Actor: a.pub.ID(), Label: role, Scope: task.Scope, Permissions: permissions,
			ExpiresAtHeight: 40, LimitsHash: nex.Hash(role), EvidenceObligation: nex.Hash("evidence")}
	}
	spec := nex.ProtocolSpec{
		Version: nex.ProtocolVersionV2, Nonce: "attempt", TaskID: task.ID(), Generation: generation,
		Purpose: task.Purpose, IntendedOutcome: "Build", Scope: task.Scope, SpecificationHash: task.SpecificationHash,
		AcceptanceHash: task.AcceptanceHash, FailurePolicyHash: task.FailurePolicyHash,
		Initiator: f.owner.pub.ID(), Participants: []nex.Public{f.owner.pub, f.worker.pub, f.witness.pub},
		WorkByHeight: 20, ReturnByHeight: 40, MaxEvents: 16, RequiredWitnesses: []string{f.witness.pub.ID()}, DissentPolicy: "record",
		Roles: []nex.RoleGrant{
			grant("owner", f.owner, nex.PermitCommit, nex.PermitDecide, nex.PermitReturn),
			grant("worker", f.worker, nex.PermitWork, nex.PermitReturn),
			grant("witness", f.witness, nex.PermitReview),
		},
		Return: nex.ReturnRequirements{SuccessArtifacts: task.Outputs, FailureArtifacts: task.FailureOutputs,
			AllowedDisposition: []string{nex.DispositionContinue, nex.DispositionRetry}},
	}
	p, err := nex.NewProtocol(spec)
	if err != nil {
		t.Fatal(err)
	}
	apply := func(a actor, cmd nex.ProtocolCommand) {
		t.Helper()
		if _, err := p.Apply(cmd, nex.Sign(a.key, "protocol", cmd), cmd.Height); err != nil {
			t.Fatalf("%s: %v", cmd.Action, err)
		}
	}
	for i, a := range []actor{f.owner, f.worker, f.witness} {
		apply(a, p.Prepare(a.pub.ID(), "", "", "admit", fmt.Sprintf("admit-%d", i), uint64(i+1)))
	}
	apply(f.owner, p.Prepare(f.owner.pub.ID(), "owner", task.Scope, "commit", "commit", 4))
	ref := nex.ArtifactRef{Digest: nex.Hash("data"), Size: 6, MediaType: "text/plain"}
	if outcome != nex.TaskIncomplete || dissent {
		cmd := p.Prepare(f.worker.pub.ID(), "worker", task.Scope, "report", "report", 5)
		cmd.Report = &nex.WorkReport{
			Outcome: nex.WorkCompleted, Stage: "work", ReasonHash: nex.Hash("done"), Evidence: []string{ref.Digest},
			Attestation: &nex.ExecutionAttestation{ProviderFamily: "anthropic"},
			Manifest:    &nex.EvidenceManifest{MethodHash: nex.Hash("method"), Outputs: []nex.NamedArtifact{{Name: "build", Ref: ref}}},
		}
		apply(f.worker, cmd)
		cmd = p.Prepare(f.witness.pub.ID(), "witness", task.Scope, "review", "review", 6)
		cmd.Review = &nex.WitnessReview{ReportHash: nex.Hash(p.View().Report), AssessmentHash: nex.Hash("assessment"),
			Dissent: dissent, Attestation: &nex.ExecutionAttestation{ProviderFamily: "google"}}
		apply(f.witness, cmd)
	}
	var artifacts []nex.TaskArtifact
	if outcome == nex.TaskIncomplete {
		cmd := p.Prepare(f.owner.pub.ID(), "owner", task.Scope, "incomplete", "close", spec.ReturnByHeight)
		cmd.Incomplete = &nex.IncompleteReturn{ReasonHash: nex.Hash("deadline")}
		apply(f.owner, cmd)
	} else {
		resolution, disposition, slot := "accept", nex.DispositionContinue, "build"
		if outcome == nex.TaskRejected {
			resolution, disposition, slot = "reject", nex.DispositionRetry, "partial"
		}
		cmd := p.Prepare(f.owner.pub.ID(), "owner", task.Scope, "resolve", "resolve", 7)
		cmd.Resolution = &nex.Resolution{ReportHash: nex.Hash(p.View().Report), Outcome: resolution, ReasonHash: nex.Hash(resolution)}
		apply(f.owner, cmd)
		view := p.View()
		cmd = p.Prepare(f.worker.pub.ID(), "worker", task.Scope, "return", "return", 8)
		cmd.Return = &nex.ReturnManifest{
			ResolutionHash: nex.Hash(view.Resolution), ReviewsHash: nex.Hash(view.Reviews), Evidence: []string{ref.Digest},
			Uncertainty: "Sample only", SafeAssumptions: []string{"For testing"}, Disposition: disposition,
			Artifacts: []nex.ReturnArtifact{{ID: slot, Commitment: ref.Digest, ReuseRestrictions: "Local only"}},
		}
		apply(f.worker, cmd)
		artifacts = []nex.TaskArtifact{{Slot: slot, Digest: ref.Digest}}
	}
	claim := nex.ClaimRequest{GoalID: task.GoalID, TaskID: task.ID(), WorkerID: f.worker.pub.ID(),
		RequestID: fmt.Sprintf("claim-%d", generation), ProtocolID: p.View().ID, ExpectedGeneration: generation - 1, LeaseUntilHeight: 41}
	lease := nex.TaskLease{GoalID: claim.GoalID, TaskID: claim.TaskID, WorkerID: claim.WorkerID, RequestID: claim.RequestID,
		ProtocolID: claim.ProtocolID, Generation: generation, LeaseUntilHeight: claim.LeaseUntilHeight}
	h := nex.TaskHandoff{Task: task, Claim: claim, ClaimSignature: nex.Sign(f.owner.key, nex.ClaimSignatureDomain, claim),
		Protocol: p.Bundle(), Result: nex.TaskResult{Lease: lease, Head: p.View().Head, Outcome: outcome, Artifacts: artifacts}}
	if _, err := nex.VerifyTaskHandoff(h, task.ID(), nex.Hash(h.Result)); err != nil {
		t.Fatal(err)
	}
	return h
}

// Appeal builds a split decision, a deadlock or an expired appeal.
func Appeal(t testing.TB, h nex.TaskHandoff, verdict string) (nex.AppealCase, nex.AppealProof, string) {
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
		Resolver: resolver.pub, Rules: nex.AppealRules{Quorum: uint64(len(votes))}, VoteByHeight: 10, ResolveByHeight: 20,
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
	a, err := nex.NewAccord(spec)
	if err != nil {
		t.Fatal(err)
	}
	apply := func(signer actor, cmd nex.AccordCommand) {
		t.Helper()
		sig, err := nex.SignAccordCommand(signer.key, cmd)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.Apply(cmd, sig, cmd.Height); err != nil {
			t.Fatalf("%s: %v", cmd.Action, err)
		}
	}
	cmd := a.Prepare(c.Resolver.ID(), nex.AppealResolverGrant, spec.Scope, "attest", "attest", 1)
	cmd.Attest = &nex.AttestPayload{EvidenceID: nex.AppealHandoffEvidence, Handoff: &h}
	apply(resolver, cmd)
	reasons := make(map[string]string)
	for i, vote := range votes {
		id := panel[i].pub.ID()
		reasons[id] = "Vote for " + vote
		cmd = a.Prepare(id, "appeal-voter-"+id, spec.Scope, "vote", fmt.Sprintf("vote-%d", i), uint64(i+2))
		cmd.Vote = &nex.VotePayload{OptionID: vote, Position: nex.BallotApprove, RationaleHash: nex.AppealRationaleHash(reasons[id])}
		apply(panel[i], cmd)
	}
	if verdict == "expired" {
		cmd = a.Prepare(c.Resolver.ID(), nex.AppealResolverGrant, spec.Scope, "expire", "close", c.ResolveByHeight)
		cmd.Expire = &nex.ExpirePayload{ReasonHash: nex.Hash("deadline")}
	} else {
		cmd = a.Prepare(c.Resolver.ID(), nex.AppealResolverGrant, spec.Scope, "resolve", "close", c.VoteByHeight)
		cmd.Resolve = &nex.ResolvePayload{ReasonHash: nex.Hash("decided")}
	}
	apply(resolver, cmd)
	return c, nex.AppealProof{Accord: a.Bundle(), Rationales: reasons}, a.View().Head
}

// WorkerKey returns the generated test key for optional publication tests.
func (f *Fixture) WorkerKey() nex.Identity { return f.worker.key }

// WitnessKey supports tests that try to link the worker to its own reviewer.
func (f *Fixture) WitnessKey() nex.Identity { return f.witness.key }
