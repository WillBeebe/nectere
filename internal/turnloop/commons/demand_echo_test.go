package commons

import (
	"context"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

// A bare DemandRev bump must not be announced. The runtime poller turns every
// "demand_updated" event into a cycle that publishes demand again.
func TestPublishDemandAnnouncesOnlyChanges(t *testing.T) {
	ctx := context.Background()
	clk := testClock()
	svc, err := Open(ctx, newTestConfig(t, clk, "pool-echo", "inc-1", 4000, 8192))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer svc.Close()

	var cursor uint64
	publish := func(rev uint64, slots int) int {
		t.Helper()
		if _, err := svc.PublishDemand(ctx, contract.DemandSpec{
			PoolID:       "pool-echo",
			SwarmID:      "swm-echo",
			RootSwarmID:  "swm-echo",
			DemandRev:    rev,
			DesiredSlots: slots,
			PriorityBand: contract.PriorityNormal,
			UpdatedAt:    clk.NowUTC(),
		}); err != nil {
			t.Fatalf("PublishDemand rev %d: %v", rev, err)
		}
		batch, err := svc.Watch(ctx, "pool-echo", cursor)
		if err != nil {
			t.Fatalf("Watch: %v", err)
		}
		cursor = batch.NextSeq
		n := 0
		for _, ev := range batch.Events {
			if ev.Kind == "demand_updated" {
				n++
			}
		}
		return n
	}

	if got := publish(1, 2); got != 1 {
		t.Fatalf("first demand: %d events, want 1", got)
	}
	if got := publish(2, 2); got != 0 {
		t.Fatalf("revision-only bump: %d events, want 0", got)
	}
	if got := publish(3, 3); got != 1 {
		t.Fatalf("changed demand: %d events, want 1", got)
	}
}
