package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/impact"
)

func TestManagerImpactAttachmentAndIsolation(t *testing.T) {
	var nilMgr *Manager
	if nilMgr.Impact() != nil {
		t.Fatalf("nil Manager.Impact() != nil")
	}
	nilMgr.SetImpactRecorder(impact.New(time.Unix(1700000000, 0).UTC()))

	m1 := newTestManagerForMemSubsystems(t)
	m2 := newTestManagerForMemSubsystems(t)

	if m1.Impact() != nil || m2.Impact() != nil {
		t.Fatalf("expected Impact() nil by default on tests/replay managers")
	}

	r1 := impact.New(time.Unix(1700000000, 0).UTC())
	r2 := impact.New(time.Unix(1700000100, 0).UTC())
	m1.SetImpactRecorder(r1)
	m2.SetImpactRecorder(r2)

	if m1.Impact() != r1 || m2.Impact() != r2 {
		t.Fatalf("manager recorder attachment mismatch")
	}

	// Prove Impact() and Record() never acquire Manager.mu.
	m1.mu.Lock()
	m1.Impact().Record(impact.SurfaceDispatch, impact.DispositionSame, impact.ReasonNoEffect)
	m1.mu.Unlock()

	m2.Impact().Record(impact.SurfacePartner, impact.DispositionChanged, impact.ReasonDifferent)

	now := time.Unix(1700000200, 0).UTC()
	rep1 := m1.Impact().Snapshot(now)
	rep2 := m2.Impact().Snapshot(now)
	if rep1.Surfaces[0].Same != 1 || rep1.Surfaces[3].Changed != 0 {
		t.Fatalf("unexpected m1 snapshot (leakage or missing record): %+v", rep1.Surfaces)
	}
	if rep2.Surfaces[0].Same != 0 || rep2.Surfaces[3].Changed != 1 {
		t.Fatalf("unexpected m2 snapshot (leakage or missing record): %+v", rep2.Surfaces)
	}

	m1.SetImpactRecorder(nil)
	if m1.Impact() != nil {
		t.Fatalf("expected nil after SetImpactRecorder(nil)")
	}
	if m2.Impact() != r2 {
		t.Fatalf("detaching m1 affected m2")
	}
}
