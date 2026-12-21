package fides_test

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nectere/v2/internal/fidestest"
	"github.com/WillBeebe/nexum/v3/nex"
)

func link(t *testing.T, principal, worker nex.Identity, goal string) fides.IdentityBinding {
	t.Helper()
	pub, err := worker.Public()
	if err != nil {
		t.Fatal(err)
	}
	proposal, err := fides.ProposeBinding(principal, pub, goal)
	if err != nil {
		t.Fatal(err)
	}
	b, err := fides.AcceptBinding(proposal, worker)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestCrossSwarmAttestedHistory(t *testing.T) {
	first, second := fidestest.New(t), fidestest.New(t)
	principal := fidestest.New(t).WorkerKey()
	observer := fidestest.New(t).WorkerKey()
	a := first.Handoff(t, 1, nex.TaskAccepted, true)
	b := second.Handoff(t, 1, nex.TaskRejected, false)
	c := second.Handoff(t, 2, nex.TaskIncomplete, false)
	pa := link(t, principal, first.WorkerKey(), a.Task.GoalID)
	pb := link(t, principal, second.WorkerKey(), b.Task.GoalID)
	pins, r := batch(a, b, c)
	pins.SubjectID = pa.Principal.ID()
	reject(t, pins, r) // never infer a link from the worker's name or model
	pins.BindingHashes = []string{nex.Hash(pa), nex.Hash(pb)}
	r.Bindings = []fides.IdentityBinding{pb, pa}
	ac, proof, head := fidestest.Appeal(t, a, nex.AppealRemand)
	pins.Appeals = []fides.AppealPin{{Case: ac, Head: head}}
	r.Appeals = []nex.AppealProof{proof}
	base := compute(t, pins, r)
	if base.Coverage != fides.Selected || base.Accepted != 1 || base.Rejected != 1 || base.Incomplete != 1 ||
		len(base.WitnessIDs) != 2 || len(base.AuthorityIDs) != 2 || base.AppealsRemanded != 1 || base.WithDissent != 1 {
		t.Fatalf("bad subject projection %+v", base)
	}
	scope := nex.Hash("observer A, goals A+B, through closeout")
	for _, key := range []nex.Identity{principal, first.WorkerKey(), second.WitnessKey()} {
		if _, err := fides.IssueAttestation(pins, r, scope, 1, key); err == nil {
			t.Fatal("participant issued its own completeness attestation")
		}
	}
	observerProof, err := fides.IssueAttestation(pins, r, scope, 7, observer)
	if err != nil {
		t.Fatal(err)
	}
	pin := observerProof.Pin()
	r.Attestation = &observerProof
	reject(t, pins, r) // a self-supplied checkpoint is insufficient
	pins.Attestation = &pin
	slices.Reverse(r.Handoffs)
	slices.Reverse(r.Bindings)
	slices.Reverse(pins.BindingHashes)
	got := compute(t, pins, r)
	if got.Coverage != fides.Attested || *got.Attestation != pin || got.ReceiptSetRoot != base.ReceiptSetRoot ||
		len(got.BindingHashes) != 2 || !slices.IsSorted(got.BindingHashes) {
		t.Fatal("invalid attested scope")
	}
	publication, err := fides.SignStanding(got, principal, time.Unix(1800000000, 0))
	if err != nil || fides.VerifyPublication(publication, pins, r) != nil {
		t.Fatal("durable subject publication failed", err)
	}
	raw, err := json.Marshal(got)
	if err != nil || strings.Contains(string(raw), "private") || strings.Contains(string(raw), a.Claim.WorkerID) || strings.Contains(string(raw), ac.Dispute) {
		t.Fatal("unexpected linked identity or raw data disclosure")
	}
	for _, mutate := range []func(*fides.AttestationPin){
		func(v *fides.AttestationPin) { v.Revision++ },
		func(v *fides.AttestationPin) { v.Digest = nex.Hash("other checkpoint") },
		func(v *fides.AttestationPin) { v.AttestorID = nex.Hash("untrusted signer") },
		func(v *fides.AttestationPin) { v.ScopeHash = nex.Hash("another period") },
	} {
		changed := pin
		mutate(&changed)
		wrong := pins
		wrong.Attestation = &changed
		reject(t, wrong, r)
	}
	// These subsets each replay successfully with matching reduced pins.
	// Neither can keep the original independent completeness claim.
	noAppeal, noProof := pins, r
	noAppeal.Appeals, noProof.Appeals = nil, nil
	reject(t, noAppeal, noProof)
	subset, only := batch(a)
	subset.SubjectID = pins.SubjectID
	subset.BindingHashes, only.Bindings = []string{nex.Hash(pa)}, []fides.IdentityBinding{pa}
	subset.Appeals, only.Appeals = pins.Appeals, r.Appeals
	compute(t, subset, only)
	subset.Attestation, only.Attestation = &pin, &observerProof
	reject(t, subset, only)
	noAtt := r
	noAtt.Attestation = nil
	reject(t, pins, noAtt)
	if err := fides.VerifyStanding(base, pins, r); err == nil {
		t.Fatal("attested verifier accepted coverage downgrade")
	}
}

func TestBindingSeparationAndCheckpointGaps(t *testing.T) {
	f := fidestest.New(t)
	h := f.Handoff(t, 1, nex.TaskAccepted, false)
	p, r := batch(h)
	// Replace just the encryption key. The signing key still belongs to
	// the reviewer even though the resulting Nexum public ID has changed.
	alias := f.WitnessKey()
	alias.Encryption = fidestest.New(t).WorkerKey().Encryption
	for _, principal := range []nex.Identity{f.WitnessKey(), alias} {
		b := link(t, principal, f.WorkerKey(), h.Task.GoalID)
		p.SubjectID = b.Principal.ID()
		p.BindingHashes, r.Bindings = []string{nex.Hash(b)}, []fides.IdentityBinding{b}
		reject(t, p, r)
	}
	p, r = batch(f.Handoff(t, 2, nex.TaskAccepted, false))
	compute(t, p, r)
	if _, err := fides.IssueAttestation(p, r, nex.Hash("scope"), 1, fidestest.New(t).WorkerKey()); err == nil {
		t.Fatal("attested history omitted generation one")
	}
}
