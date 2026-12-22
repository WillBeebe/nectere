package swarm

import (
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestGuideReportFreezesModelAttribution(t *testing.T) {
	const original = "gpt-6-astra"
	const revision = "gpt-6.3-astra"
	for _, tc := range []struct {
		name     string
		before   []string
		attested string
		stable   bool
	}{
		{"switch after report", nil, "", true},
		{"switch and return before report", []string{"another-model", original}, "", false},
		{"new checkpoint", []string{revision}, "", false},
		{"different effort on one guide", []string{original + ":high"}, "", false},
		{"attested new checkpoint", nil, revision, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := guideRoutingFixture(t)
			addGuideWorker(f, "engineer", original, true)
			f.task("change", "Implement handler", func(r *CreateTaskRequest) { r.CostTier = CostTierStandard })
			claimed := f.claim("change", "engineer", func(r *ClaimTaskRequest) { r.Witnesses = []string{"witness"} })
			ls := f.live()
			switchTo := func(id string) {
				t.Helper()
				ls.mu.Lock()
				defer ls.mu.Unlock()
				mem := ls.aggregate.Member("engineer")
				_, err := ls.aggregate.SwitchMemberModel(lifecycle.MemberModelSwitch{
					Expected: lifecycle.ObserveEnrollment(mem), Enum: id, Label: id, Requested: id,
					Family: mem.ModelFamily, CostTier: mem.CostTier, Now: time.Now().UTC(),
				})
				noErr(t, err, "switch model")
			}
			for _, id := range tc.before {
				switchTo(id)
			}
			report := f.report("engineer", "change", "deliverable", func(r *ReportWorkRequest) {
				if tc.attested != "" {
					r.Attestation = &nex.ExecutionAttestation{ModelID: tc.attested}
				}
			})
			if claimed.ClaimModelSHA256 == "" || report.ReportModelStable != tc.stable {
				t.Fatalf("claim identified=%t stable=%t, want %t", claimed.ClaimModelSHA256 != "", report.ReportModelStable, tc.stable)
			}
			if tc.stable {
				switchTo("another-model")
			} else {
				switchTo(original)
			}
			ls.mu.RLock()
			observed := guideObservation(ls.aggregate.Task("change"), "accept")
			ls.mu.RUnlock()
			if observed.Guide != claimed.ModelGuide.Model || observed.Mixed == tc.stable {
				t.Fatalf("post-report switch changed attribution: %+v", observed)
			}
		})
	}
}

func TestGuideReportNeedsConcreteRemoteAttestation(t *testing.T) {
	mem := &MemberRecord{Transport: TransportComlink, ModelEnum: "gpt-6-astra"}
	task := &TaskRecord{ClaimModelSHA256: claimModelSHA256(mem)}
	if reportModelStable(task, mem, nil) || !reportModelStable(task, mem, &nex.ExecutionAttestation{ModelID: mem.ModelEnum}) {
		t.Fatal("remote report requires the claimed concrete model")
	}
	mem.ModelEnum = "gpt-6.3-astra"
	if reportModelStable(task, mem, &nex.ExecutionAttestation{ModelID: mem.ModelEnum}) {
		t.Fatal("same-guide substitution accepted without a timestamp change")
	}
}
