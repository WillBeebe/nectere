package fides_test

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/fides"
	"github.com/WillBeebe/nectere/internal/fidestest"
	"github.com/WillBeebe/nexum/v3/nex"
)

func batch(handoffs ...nex.TaskHandoff) (fides.Pins, fides.Receipts) {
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
		!slices.Equal(s.WitnessIDs, first.Protocol.Spec.RequiredWitnesses) ||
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
	for _, pair := range [][]nex.TaskHandoff{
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
	for _, event := range h.Protocol.Events {
		if review := event.Command.Review; review != nil {
			review.Dissent = true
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
