package v3

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAccordSupportKeepsValuesDetachedAndOperationKeysSeparate(t *testing.T) {
	owner := &AccordSupport{}
	spec := nex.PublicAccordV3Spec{WireGeneration: nex.WireGenerationV3, Participants: []nex.Public{{Signing: []byte{1, 2, 3}}}}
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

func TestAccordSupportBoundedSpecLRUEvictionAndTouch(t *testing.T) {
	owner := NewAccordSupport(4)
	if got := owner.MaxCacheEntries(); got != 4 {
		t.Fatalf("MaxCacheEntries() = %d, want 4", got)
	}
	for i := range 6 {
		owner.StoreSpec(fmt.Sprintf("s:acc-%d", i), nex.PublicAccordV3Spec{
			WireGeneration: nex.WireGenerationV3,
			Nonce:          fmt.Sprintf("nonce-%d", i),
		})
	}
	if got := owner.SpecLen(); got != 4 {
		t.Fatalf("SpecLen() = %d, want 4", got)
	}
	if _, ok := owner.Spec("s:acc-0"); ok {
		t.Fatal("expected oldest spec s:acc-0 to be evicted")
	}
	if _, ok := owner.Spec("s:acc-1"); ok {
		t.Fatal("expected s:acc-1 to be evicted")
	}
	// Touch s:acc-2 so s:acc-3 becomes the LRU victim.
	got, ok := owner.Spec("s:acc-2")
	if !ok || got.Nonce != "nonce-2" {
		t.Fatalf("expected s:acc-2 to remain cached, got ok=%v spec=%+v", ok, got)
	}
	owner.StoreSpec("s:acc-new", nex.PublicAccordV3Spec{WireGeneration: nex.WireGenerationV3, Nonce: "nonce-new"})
	if _, ok := owner.Spec("s:acc-3"); ok {
		t.Fatal("expected s:acc-3 to be evicted after touching s:acc-2")
	}
	if _, ok := owner.Spec("s:acc-2"); !ok {
		t.Fatal("expected touched s:acc-2 to remain cached")
	}
	owner.ForgetSpec("s:acc-2")
	if _, ok := owner.Spec("s:acc-2"); ok {
		t.Fatal("expected ForgetSpec to remove s:acc-2")
	}
}

func TestAccordSupportNeverEvictsOpenProposalsAndEvictsClosed(t *testing.T) {
	owner := NewAccordSupport(4)
	for i := range 8 {
		owner.StoreProposal(fmt.Sprintf("s:open-%d", i), ProposalPolicy{
			RequireClose: true,
			MinProposals: 1,
			Closed:       false,
		})
	}
	if got := owner.ProposalLen(); got != 8 {
		t.Fatalf("expected all 8 open proposals retained above cap, got %d", got)
	}
	for i := range 8 {
		pol, ok := owner.Proposal(fmt.Sprintf("s:open-%d", i))
		if !ok || pol.Closed || !pol.RequireClose {
			t.Fatalf("open proposal %d lost or mutated under cache pressure: ok=%v pol=%+v", i, ok, pol)
		}
	}

	// Closing a single proposal while >cap others remain open must keep the just-closed
	// entry readable while leaving all open entries intact.
	owner.CloseProposal("s:open-0")
	pol0, ok := owner.Proposal("s:open-0")
	if !ok || !pol0.Closed {
		t.Fatalf("expected just-closed proposal s:open-0 to remain readable, got ok=%v pol=%+v", ok, pol0)
	}

	// Close the rest: older closed entries should evict back down to the cap.
	for i := 1; i < 8; i++ {
		owner.CloseProposal(fmt.Sprintf("s:open-%d", i))
	}
	if got := owner.ProposalLen(); got > 4 {
		t.Fatalf("expected closed proposals to evict back to <= 4, got %d", got)
	}
	// Storing another closed entry keeps cache bounded at cap.
	owner.StoreProposal("s:closed-extra", ProposalPolicy{Closed: true})
	if got := owner.ProposalLen(); got != 4 {
		t.Fatalf("ProposalLen() = %d, want 4", got)
	}
}

func TestAccordSupportZeroValueAndConcurrency(t *testing.T) {
	var owner AccordSupport
	if got := owner.MaxCacheEntries(); got != DefaultMaxAccordCacheEntries {
		t.Fatalf("zero-value MaxCacheEntries() = %d, want %d", got, DefaultMaxAccordCacheEntries)
	}

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 32 {
				k := fmt.Sprintf("swm:%d:%d", id, i)
				owner.StoreSpec(k, nex.PublicAccordV3Spec{WireGeneration: nex.WireGenerationV3, Nonce: k})
				_, _ = owner.Spec(k)
				owner.StoreProposal(k, ProposalPolicy{RequireClose: true, Closed: i%2 == 0})
				if i%3 == 0 {
					owner.CloseProposal(k)
				}
				_, _ = owner.Proposal(k)
				if i%5 == 0 {
					owner.ForgetSpec(k)
					owner.ForgetProposal(k)
				}
			}
		}(g)
	}
	wg.Wait()
	if got := owner.SpecLen(); got > DefaultMaxAccordCacheEntries {
		t.Fatalf("SpecLen() exceeded cap: %d > %d", got, DefaultMaxAccordCacheEntries)
	}
}
