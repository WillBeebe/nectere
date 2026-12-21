package swarm

import (
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/modelguide"
)

func TestModelGuideLeaseAndSettlement(t *testing.T) {
	f := guideRoutingFixture(t)
	addGuideWorker(f, "engineer", "implementation-specialist", true)
	f.task("change", "Implement handler", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard })
	claimed := f.claim("change", "engineer", func(r *ClaimTaskRequest) { r.Witnesses = []string{"witness"} })
	a := claimed.ModelGuide
	if a.Score != 90 || !a.Allowed || !strings.Contains(a.Prompt(), a.Brief) || a.Brief == "" {
		t.Fatalf("claim has no working brief: %+v", a)
	}
	settled := f.complete("change", "engineer", "witness", "completed deliverable")
	ls := f.live()
	pub, ok, err := ls.vault.PublicKey(RoleCoordinator)
	if !ok || err != nil {
		t.Fatal(err)
	}
	var observed []modelguide.Observation
	err = modelguide.WalkEvidence(ls.dir, pub.ID(), func(o modelguide.Observation) error { observed = append(observed, o); return nil })
	if err != nil || len(observed) != 2 {
		t.Fatalf("evidence %+v, %v", observed, err)
	}
	r, v := observed[0], observed[1]
	if r.Outcome == "approve" {
		r, v = v, r
	}
	if v.Outcome != "approve" || v.Work.Role != "review" || !v.Work.ReadOnly {
		t.Fatalf("incorrect review: %+v", v)
	}
	if r.Head != settled.ProtocolHead || r.Outcome != "accept" || !r.Completed || r.Mixed || r.Guide != a.Model || r.Revision != a.Digest || r.Generation != claimed.Generation {
		t.Fatalf("incorrect evidence: %+v", r)
	}
}

func TestModelGuideRanksIndependentWitnesses(t *testing.T) {
	f := guideRoutingFixture(t)
	addGuideWorker(f, "dev", "implementation-specialist", true)
	f.spawn("zreview", RoleVerifier, "", parked)
	ls := f.live()
	ls.mu.Lock()
	editMemberFixtureLocked(ls, "zreview", func(m *MemberRecord) { m.ModelEnum = "review-specialist" })
	ls.mu.Unlock()
	f.task("patch", "Implement change")
	task := f.claim("patch", "dev", func(req *ClaimTaskRequest) { req.WitnessStrategy = "least_loaded"; req.WitnessCount = 1 })
	if len(task.RequiredWitnesses) != 1 || task.RequiredWitnesses[0] != "zreview" {
		t.Fatalf("wrong reviewer %v", task.RequiredWitnesses)
	}
}
