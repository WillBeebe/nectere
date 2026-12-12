package v3

import (
	"bytes"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAccordSupportKeepsValuesDetachedAndOperationKeysSeparate(t *testing.T) {
	owner := &AccordSupport{}
	spec := nex.AccordSpec{Version: 3, Participants: []nex.Public{{Signing: []byte{1, 2, 3}}}}
	owner.StoreSpec("s:a", spec)
	spec.Participants[0].Signing[0] = 9
	first, ok := owner.Spec("s:a")
	if !ok || !bytes.Equal(first.Participants[0].Signing, []byte{1, 2, 3}) {
		t.Fatalf("input changed cached spec: %+v", first)
	}
	first.Participants[0].Signing[1] = 9
	second, _ := owner.Spec("s:a")
	if !bytes.Equal(second.Participants[0].Signing, []byte{1, 2, 3}) {
		t.Fatal("read escaped mutable cache state")
	}
	owner.StoreProposal("s:a", ProposalPolicy{RequireClose: true})
	owner.CloseProposal("s:a")
	policy, ok := owner.Proposal("s:a")
	if !ok || !policy.Closed || !policy.RequireClose {
		t.Fatalf("proposal=%+v", policy)
	}
	release := owner.Acquire("s", "a")
	defer release()
	same := make(chan struct{})
	go func() { done := owner.Acquire("s", "a"); defer done(); close(same) }()
	other := make(chan struct{})
	go func() { done := owner.Acquire("s", "b"); defer done(); close(other) }()
	select {
	case <-other:
	case <-time.After(time.Second):
		t.Fatal("unrelated Accord operation blocked")
	}
	select {
	case <-same:
		t.Fatal("same Accord operation bypassed reservation")
	default:
	}
	release()
	select {
	case <-same:
	case <-time.After(time.Second):
		t.Fatal("release did not unblock operation")
	}
	owner.ForgetSpec("s:a")
	owner.ForgetProposal("s:a")
	if _, ok := owner.Spec("s:a"); ok {
		t.Fatal("spec survived cache invalidation")
	}
	if _, ok := owner.Proposal("s:a"); ok {
		t.Fatal("proposal survived cache invalidation")
	}
}
