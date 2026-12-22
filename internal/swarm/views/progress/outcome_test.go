package progress

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func outcomeFixture() *model.SwarmSnapshot {
	lease := nex.TaskLease{TaskID: "task", ProtocolID: "attempt", Generation: 2}
	result := nex.TaskResult{Head: "final", Outcome: nex.TaskAccepted, Lease: lease}
	reported := time.Unix(100, 0).UTC()
	task := &model.TaskRecord{
		Name: "format", Purpose: "Keep calendar dates stable", Status: model.TaskStatusAccepted,
		TaskID: lease.TaskID, ProtocolID: lease.ProtocolID, Generation: lease.Generation, Lease: &lease, ProtocolHead: result.Head,
		ReportSummary: "Invoices now share a formatter.", ReportedAt: &reported, ReportHash: "r2", ReportOutcome: nex.WorkCompleted,
		Assignee: "worker", RequiredWitnesses: []string{"verifier"},
		Reviews: []model.ReviewRecord{{Witness: "verifier", WitnessID: "v1", Timestamp: reported.Add(time.Second), ReceiptHash: "w2"}},
		Result:  &result, ResultHash: nex.Hash(result), Outcome: result.Outcome,
	}
	return &model.SwarmSnapshot{
		SwarmID: "run", BoardSeq: 27, Title: "Calendar", GoalPurpose: "Preserve printed dates", Status: model.SwarmStatusCompleted,
		Members: map[string]*model.MemberRecord{"worker": {PublicID: "a"}, "verifier": {PublicID: "v1"}},
		Tasks:   map[string]*model.TaskRecord{"format": task},
	}
}

func outcomeFor(s *model.SwarmSnapshot) Outcome {
	return BuildOutcome(s, ComputeEffectiveTaskStats(s), OutcomeInputs{Escalatable: func(kind string) bool { return kind == "permission" }})
}

func TestOutcomeVerdicts(t *testing.T) {
	for _, tc := range []struct {
		name, work, acceptance, verification string
		edit                                 func(*model.SwarmSnapshot, *model.TaskRecord)
	}{
		{"reviewed local", "completed", "accepted", "reviewed", func(_ *model.SwarmSnapshot, _ *model.TaskRecord) {}},
		{"advisory dissent", "completed", "accepted_with_dissent", "reviewed", func(_ *model.SwarmSnapshot, t *model.TaskRecord) {
			t.DissentPolicy = "record"
			t.Reviews[0].Dissent = true
		}},
		{"blocking dissent", "incomplete", "rejected", "failed", func(_ *model.SwarmSnapshot, t *model.TaskRecord) { t.Reviews[0].Dissent = true }},
		{"missing quorum", "incomplete", "unknown", "reported", func(_ *model.SwarmSnapshot, t *model.TaskRecord) {
			t.RequiredWitnesses = append(t.RequiredWitnesses, "v2")
		}},
		{"self review", "incomplete", "unknown", "stale", func(_ *model.SwarmSnapshot, t *model.TaskRecord) { t.Reviews[0].Witness = t.Assignee }},
		{"earlier review", "incomplete", "unknown", "stale", func(_ *model.SwarmSnapshot, t *model.TaskRecord) {
			t.Reviews[0].Timestamp = t.ReportedAt.Add(-time.Minute)
		}},
		{"old handoff", "incomplete", "unknown", "stale", func(_ *model.SwarmSnapshot, t *model.TaskRecord) {
			t.Result.Lease.Generation--
			t.ResultHash = nex.Hash(*t.Result)
		}},
		{"wrong result hash", "incomplete", "unknown", "stale", func(_ *model.SwarmSnapshot, t *model.TaskRecord) { t.ResultHash = "prior" }},
		{"no handoff", "incomplete", "unknown", "reviewed", func(_ *model.SwarmSnapshot, t *model.TaskRecord) { t.Result = nil }},
		{"awaiting decision", "incomplete", "partial", "reviewed", func(s *model.SwarmSnapshot, _ *model.TaskRecord) {
			s.Accords = map[string]*model.AccordRecord{"vote": {Phase: nex.AccordPhaseOpen}}
		}},
		{"failed decision", "incomplete", "rejected", "reviewed", func(s *model.SwarmSnapshot, _ *model.TaskRecord) {
			s.Accords = map[string]*model.AccordRecord{"vote": {Phase: nex.AccordPhaseExpired}}
		}},
		{"unfinished child", "incomplete", "partial", "reviewed", func(s *model.SwarmSnapshot, _ *model.TaskRecord) {
			s.Lineage = &model.SwarmLineage{ChildSwarmIDs: []string{"unconfirmed"}}
		}},
		{"forced finish", "incomplete", "partial", "reported", func(s *model.SwarmSnapshot, _ *model.TaskRecord) {
			s.Tasks["pending"] = &model.TaskRecord{Name: "pending", Status: model.TaskStatusActive}
		}},
		{"cancelled", "cancelled", "accepted", "reviewed", func(s *model.SwarmSnapshot, _ *model.TaskRecord) { s.Status = model.SwarmStatusCancelled }},
		{"reopened", "active", "pending", "stale", func(s *model.SwarmSnapshot, t *model.TaskRecord) {
			s.Status = model.SwarmStatusActive
			t.Status = model.TaskStatusActive
			t.Generation++
		}},
		{"failed check", "blocked", "rejected", "failed", func(s *model.SwarmSnapshot, t *model.TaskRecord) {
			s.Status = model.SwarmStatusActive
			t.Status = model.TaskStatusReported
			t.ReportOutcome = nex.WorkFailedSafely
		}},
		{"empty", "empty", "unknown", "unknown", func(s *model.SwarmSnapshot, _ *model.TaskRecord) { s.Status = model.SwarmStatusActive; s.Tasks = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := outcomeFixture()
			tc.edit(s, s.Tasks["format"])
			before, _ := json.Marshal(s)
			got := outcomeFor(s)
			after, _ := json.Marshal(s)
			if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(got, outcomeFor(s)) {
				t.Fatal("outcome must be stable and detached")
			}
			if got.Work != tc.work || got.Acceptance != tc.acceptance || got.Verification != tc.verification || got.ViewRevision != s.BoardSeq || got.Text == "" {
				t.Fatalf("unexpected outcome: %+v", got)
			}
		})
	}
}

func TestOutcomeExcludedTasksDoNotSupplyEvidence(t *testing.T) {
	for _, status := range []string{model.TaskStatusSkipped, model.TaskStatusBypassed, model.TaskStatusCancelled, model.TaskStatusSuperseded} {
		s := outcomeFixture()
		s.Tasks["format"].Status = status
		got := outcomeFor(s)
		if got.Work != "incomplete" || got.Subject != nil || got.Acceptance != "unknown" || len(got.Evidence) != 0 || strings.Contains(got.Text, "Invoices") {
			t.Fatalf("excluded %s supplied success: %+v", status, got)
		}
	}
}

func TestOutcomeClaimsAndAttentionAreScoped(t *testing.T) {
	s := outcomeFixture()
	task := s.Tasks["format"]
	task.OwnedPaths = []string{"private/file.go"}
	task.Artifacts = map[string]nex.ArtifactRef{"execution_receipt": {Digest: "claim"}}
	task.ReportSummary = "\x1b[1mReported\n" + strings.Repeat("待", 300)
	view := outcomeFor(s)
	if !strings.Contains(view.Text, "Current test status is unknown") || strings.Contains(view.Text, "private/") || strings.ContainsAny(view.Summary, "\x1b\n") || len([]rune(view.Summary)) > 280 {
		t.Fatalf("misleading or unbounded material %+v", view)
	}
	s.Attention = []model.AttentionEvent{{Kind: "permission", Pending: false}, {Kind: "wake", Pending: true}}
	for i := 0; i < 12; i++ {
		s.Attention = append(s.Attention, model.AttentionEvent{ID: "a", Kind: "permission", Revision: "rev", Pending: true, Summary: "May I publish?", Detail: "hidden"})
	}
	got := outcomeFor(s)
	if got.AttentionCount != 12 || len(got.Attention) != maxOutcomeRows || got.Attention[0].Revision != "rev" || got.Actions[0] != "inspect_attention" || !strings.HasPrefix(got.Text, "Needs attention") || strings.Contains(got.Text, "hidden") || got.ViewToken == view.ViewToken {
		t.Fatalf("attention: %+v", got)
	}
	s.Attention[2].Revision = "changed"
	if outcomeFor(s).ViewToken == got.ViewToken {
		t.Fatal("same board cursor with changed event needs a new token")
	}
	if outcomeFor(nil).Work != "unknown" {
		t.Fatal("nil snapshot")
	}
}

func TestOutcomeSubmittingAndFailedRecheck(t *testing.T) {
	s := outcomeFixture()
	s.Attention = []model.AttentionEvent{{Pending: true, Kind: "permission", DecisionState: "submitting"}}
	o := outcomeFor(s)
	if o.AttentionCount != 0 || !strings.Contains(o.Summary, "confirmation") {
		t.Fatalf("repeated pending prompt %+v", o)
	}
	bad := o.WithInvalidHandoff(true)
	if bad.Verification != "failed" || bad.Work != "incomplete" || strings.Contains(bad.Text, "verified") {
		t.Fatalf("failed verification %+v", bad)
	}
	code := 2
	nonzero := o.WithVerifiedEvidence([]OutcomeEvidence{{Kind: "execution", ExitCode: &code}})
	if nonzero.Verification != "failed" || !strings.Contains(nonzero.Summary, "exited 2") {
		t.Fatalf("failed check %+v", nonzero)
	}
}
