package mcp

import (
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
)

func TestSwarmStatusWaitForChange(t *testing.T) {
	h := newMCPTestHarness(t)
	const coordinator = "coord"
	snap := h.init(t, coordinator, "Wait test", "Deliver results", nil)
	status := h.sc(t, coordinator, "nex_swarm_status", map[string]any{"after_seq": 0, "wait_seconds": 1})
	got := status["swarm"].(*swarm.SwarmSnapshot)
	if got.SwarmID != snap.SwarmID || got.BoardSeq == 0 || got.Members["coordinator"].WaitingExplicit {
		t.Fatal("status wait should return the current board without parking the coordinator")
	}
	h.assertErr(t, coordinator, "nex_swarm_status", map[string]any{"wait_seconds": 1}, "after_seq")
	h.assertErr(t, coordinator, "nex_swarm_status", map[string]any{"after_seq": -1}, "nonnegative")
	h.assertErr(t, coordinator, "nex_swarm_status", map[string]any{"after_seq": 0, "wait_seconds": 21}, "between 0 and 20")
}
