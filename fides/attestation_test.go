package fides

import (
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAttestation(t *testing.T) {
	signer, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	subject, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := subject.Public()
	if err != nil {
		t.Fatal(err)
	}
	s := Standing{Schema: Schema, SubjectID: pub.ID(), ReceiptSetRoot: nex.Hash("receipts"), Coverage: Selected}
	a, err := signAttestation(s, nex.Hash("scope"), 1, signer)
	if err != nil {
		t.Fatal(err)
	}
	pin := a.Pin()
	if err := verifyAttestation(s, pin, a, Receipts{}); err != nil {
		t.Fatal(err)
	}
	changed := s
	changed.Accepted++
	if verifyAttestation(changed, pin, a, Receipts{}) == nil {
		t.Fatal("accepted modified standing")
	}
	p := pin
	p.Revision++
	if verifyAttestation(s, p, a, Receipts{}) == nil {
		t.Fatal("accepted modified pin")
	}
	altered := a
	altered.ScopeHash = nex.Hash("other")
	if verifyAttestation(s, pin, altered, Receipts{}) == nil {
		t.Fatal("accepted modified scope")
	}
	h := nex.TaskHandoff{}
	h.Task.Authority = a.Attestor
	if verifyAttestation(s, pin, a, Receipts{Handoffs: []nex.TaskHandoff{h}}) == nil {
		t.Fatal("accepted authority")
	}
	h.Task.Authority = pub
	h.Protocol.Spec.Participants = []nex.Public{a.Attestor}
	if verifyAttestation(s, pin, a, Receipts{Handoffs: []nex.TaskHandoff{h}}) == nil {
		t.Fatal("accepted participant")
	}
	alias := a.Attestor
	alias.Encryption = append([]byte(nil), pub.Encryption...)
	h.Task.Authority = alias
	h.Protocol.Spec.Participants = nil
	if verifyAttestation(s, pin, a, Receipts{Handoffs: []nex.TaskHandoff{h}}) == nil {
		t.Fatal("accepted authority with aliased signing key")
	}
	plan := nex.GoalPlan{Spec: nex.GoalSpec{Planners: []nex.Public{alias}}}
	if verifyAttestation(s, pin, a, Receipts{Plan: &plan}) == nil {
		t.Fatal("accepted plan signer with aliased signing key")
	}
	proof := nex.AppealProof{}
	proof.Accord.Spec.Participants = []nex.Public{a.Attestor}
	if verifyAttestation(s, pin, a, Receipts{Appeals: []nex.AppealProof{proof}}) == nil {
		t.Fatal("accepted appeal participant")
	}
	if _, err := signAttestation(s, nex.Hash("scope"), 0, signer); err == nil {
		t.Fatal("accepted zero revision")
	}
	if _, err := signAttestation(s, "bad", 1, signer); err == nil {
		t.Fatal("accepted invalid scope")
	}
}

func TestAppealSignerSeparation(t *testing.T) {
	observer, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := observer.Public()
	if err != nil {
		t.Fatal(err)
	}
	other, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	otherPub, err := other.Public()
	if err != nil {
		t.Fatal(err)
	}
	alias := otherPub
	alias.Signing = pub.Signing
	task := nex.AppealCase{InterestedParties: []nex.Public{alias}}
	if checkAttestedScope(nil, Pins{Appeals: []AppealPin{{Case: task}}}, pub) == nil {
		t.Fatal("accepted interested party as an observer")
	}
	for _, c := range []nex.AppealCase{
		{Resolver: alias},
		{Panel: []nex.AppealReviewer{{Identity: alias}}},
	} {
		for _, b := range []IdentityBinding{{Principal: pub, Worker: otherPub}, {Principal: otherPub, Worker: pub}} {
			if checkAppealIndependence([]AppealPin{{Case: c}}, []IdentityBinding{b}) == nil {
				t.Fatal("accepted linked subject in an appeal decision")
			}
		}
	}
}
