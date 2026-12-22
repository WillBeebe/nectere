package swarm

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/fides"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAcceptFidesBinding(t *testing.T) {
	h := newTestHarness(t)
	f := h.initSwarm("coord-fides", "Fides", "Check local worker countersigning")
	f.spawn("alice", RoleWorker, "")
	f.spawn("bob", RoleWorker, "")
	f.spawn("reviewer", RoleVerifier, "")
	ls, err := h.mgr.getLive(f.id)
	if err != nil {
		t.Fatal(err)
	}
	principal, p := v3TestIdentity(t)
	propose := func(name, goal string) fides.IdentityBinding {
		t.Helper()
		worker, ok, err := ls.vault.PublicKey(name)
		if err != nil || !ok {
			t.Fatalf("worker %s unavailable: %v", name, err)
		}
		b, err := fides.ProposeBinding(principal, worker, goal)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	goal := f.snap.NexumGoalID
	b := propose("alice", goal)
	got, err := h.mgr.AcceptFidesBinding(f.id, "alice", p.ID(), b)
	if err != nil || fides.VerifyBinding(got) != nil {
		t.Fatalf("invalid countersignature: %v", err)
	}
	for _, tc := range []struct {
		name, member, expected string
		proposal               fides.IdentityBinding
	}{
		{"wrong goal", "alice", p.ID(), propose("alice", nex.Hash("other goal"))},
		{"wrong principal", "alice", b.Worker.ID(), b},
		{"missing principal", "alice", "", b},
		{"wrong member", "bob", p.ID(), b},
		{"wrong worker", "alice", p.ID(), propose("bob", goal)},
		{"verifier", "reviewer", p.ID(), propose("reviewer", goal)},
		{"already signed", "alice", p.ID(), got},
		{"unknown", "unknown", p.ID(), b},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if result, err := h.mgr.AcceptFidesBinding(f.id, tc.member, tc.expected, tc.proposal); err == nil || len(result.WorkerSignature) != 0 {
				t.Fatal("expected proposal rejection")
			}
		})
	}
}
