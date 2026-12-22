package exchange

import (
	"context"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
)

// Exercise the answered-call offer, agreement and grant without requiring a
// local execution backend. TestComputeExchange separately covers execution.
func TestNativeOfferOnHandsets(t *testing.T) {
	a, b := pairedBridges(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	h := newOfferHarness(t, time.Now)
	if err := h.prov.ledger.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	attach := func(base *endpoint, local, peer *comlinkbridge.Bridge) *endpoint {
		t.Helper()
		e := &endpoint{config: base.config, keys: base.keys, bridge: local, ledger: base.ledger}
		e.config.Peer = peer.Number
		e.config.DaemonID = peer.Federation.DaemonPublic().ID()
		if err := local.SetCompute(peer.Number, func() compute.Quote { return compute.Quote{} }, e.handle); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = local.SetCompute(peer.Number, nil, nil) })
		return e
	}
	requester := attach(h.req, a, b)
	provider := attach(h.prov, b, a)
	if _, err := requester.request(ctx, Command{Op: "offer"}); err == nil {
		t.Fatal("offer before bidirectional probes")
	}
	for _, e := range []*endpoint{requester, provider} {
		if err := e.probe(ctx); err != nil {
			t.Fatal(err)
		}
	}
	offer := func() *compute.Job {
		t.Helper()
		reply, err := requester.request(ctx, Command{Op: "offer"})
		if err != nil || reply.Offer == nil || reply.Decision != nil {
			t.Fatalf("offer: %v", err)
		}
		if err := provider.config.Profile.Permits(*reply.Offer); err != nil {
			t.Fatal(err)
		}
		return reply.Offer
	}
	first, second := offer(), offer()
	if first.Request.RequestID == second.Request.RequestID {
		t.Fatal("reused offer ID")
	}
	reserve := func(job *compute.Job, want string) compute.Decision {
		t.Helper()
		got, err := requester.request(ctx, Command{Op: "reserve", Job: job})
		if err != nil || got.Decision == nil || got.Decision.State != want {
			t.Fatalf("expected %s, got %+v: %v", want, got.Decision, err)
		}
		return *got.Decision
	}
	grant := reserve(first, compute.Granted)
	reserve(second, compute.Denied)
	if replay := reserve(first, compute.Granted); replay.Fence != grant.Fence {
		t.Fatal("lost grant on replay")
	}
	if _, err := provider.ledger.Finish(ctx, first.Request.RequestID, grant.Fence, nil, "withdrawn before start"); err != nil {
		t.Fatal(err)
	}
	reserve(first, compute.Released)
	reserve(second, compute.Denied)
	next := reserve(offer(), compute.Granted)
	if next.Fence <= grant.Fence {
		t.Fatal("new grant failed to advance fence")
	}
	if _, err := provider.ledger.Finish(ctx, next.Request.Job.Request.RequestID, next.Fence, nil, "test complete"); err != nil {
		t.Fatal(err)
	}
}
