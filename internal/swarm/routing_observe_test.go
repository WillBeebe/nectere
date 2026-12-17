package swarm

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func routingFixture(t *testing.T, mode string) (*Manager, *SwarmSnapshot, *TaskRecord) {
	t.Helper()
	t.Setenv("NECTERE_SPECIALIST_ROUTING", mode)
	m := &Manager{routing: newRoutingLedger(t.TempDir())}
	if err := m.LoadAgentRegistry(filepath.Join("..", "..")); err != nil {
		t.Fatal(err)
	}
	task := &TaskRecord{Name: "private-name", Purpose: "Prepare a sealed ballot blueprint for private-topic", Status: TaskStatusUnclaimed, ReadOnly: true}
	s := &SwarmSnapshot{SwarmID: "private-swarm", WorkspaceURIs: []string{"/private-workspace"}, Tasks: map[string]*TaskRecord{task.Name: task}, Members: map[string]*MemberRecord{}}
	m.observeRouting(s, []*TaskRecord{task})
	return m, s, task
}

func TestRoutingDefaultObservation(t *testing.T) {
	m, s, task := routingFixture(t, "")
	if RoutingSummary(m, s) != nil || RoutingAdvice(m, s) != "" || task.RequiredAgent != "" {
		t.Fatal("default changed the prompt or assignment")
	}
	for range 5 {
		m.observeRouting(s, nil)
	}
	d := RoutingDetail(m, s)
	if len(d.Observations) != 1 || d.Observations[0].Considered != 43 || d.Observations[0].Recommendation != "accord-stage-architect" || d.Observations[0].Offered {
		t.Fatalf("observations: %+v", d.Observations)
	}
	task.Assignee = "private-worker"
	s.Members[task.Assignee] = &MemberRecord{Role: RoleWorker, Agent: "accord-stage-architect", ModelEnum: "/private-path"}
	start := time.Now()
	end := start.Add(5500 * time.Millisecond)
	task.ClaimedAt, task.ReportedAt = &start, &end
	task.Status = TaskStatusReported
	m.observeRouting(s, nil)
	task.Status = TaskStatusAccepted
	s.Members["review"] = &MemberRecord{Role: RoleVerifier, Agent: "verifier", ModelEnum: "review_model"}
	task.Reviews = []ReviewRecord{{Witness: "review", Dissent: true}}
	m.observeRouting(s, nil)
	d = RoutingDetail(m, s)
	if len(d.Observations) != 2 {
		t.Fatalf("worker and review stages: %+v", d.Observations)
	}
	for _, r := range d.Observations {
		if r.State != TaskStatusAccepted || !r.Dissent || !r.Reviewed || r.WorkMS == nil || *r.WorkMS != 5500 {
			t.Fatalf("missing outcome: %+v", r)
		}
		if r.ReviewStep && (r.Selected == "accord-stage-architect" || r.Model != "review_model") {
			t.Fatal("misattributed worker")
		}
		if !r.ReviewStep && (r.Selected != "accord-stage-architect" || r.Model != "") {
			t.Fatal("wrong worker or unsanitized model")
		}
	}
	l := m.routing
	l.flush(time.Now())
	raw, err := os.ReadFile(l.path)
	if err != nil || strings.Contains(string(raw), "private-") {
		t.Fatalf("missing or sensitive ledger: %v", err)
	}
	if fi, err := os.Stat(l.path); err != nil || fi.Mode().Perm()&0077 != 0 {
		t.Fatal("ledger accessible to others")
	}
	l.flush(time.Now().Add(routingWindow))
	if got := newRoutingLedger(filepath.Dir(l.path)); len(got.rows) != 0 {
		t.Fatal("expired rows reloaded")
	}
}

func TestRoutingDeclineAndCohort(t *testing.T) {
	m, s, task := routingFixture(t, "suggest")
	c := RoutingSummary(m, s).Decisions[0]
	if !strings.Contains(RoutingAdvice(m, s), c.SuggestedID) || !DeclineRouting(m, s, c.ID) {
		t.Fatal("missing advice or decline")
	}
	m.routing.flush(time.Now())
	m.routing = newRoutingLedger(filepath.Dir(m.routing.path))
	if RoutingAdvice(m, s) != "" || !m.routing.rows[c.ID].Offered {
		t.Fatal("forgot prior response")
	}
	task.Generation = 2
	if RoutingAdvice(m, s) == "" || DeclineRouting(m, s, c.ID) {
		t.Fatal("new generation affected by stale decline")
	}
	m.routing.mode = "pilot"
	arms := map[string]bool{}
	for i := range 30 {
		s.SwarmID = fmt.Sprint(i)
		arm := m.routing.cohort(s.SwarmID)
		arms[arm] = true
		if arm != m.routing.cohort(s.SwarmID) || RoutingAdvice(m, s) != "" {
			t.Fatal("unstable cohort or ballot in release-only pilot")
		}
	}
	if !arms["observe"] || !arms["suggest"] {
		t.Fatal("missing arm")
	}
	m.routing.mode = "suggest"
	s.Tasks["a-pinned"] = &TaskRecord{Name: "a-pinned", RequiredAgent: "external-ci-incident-responder", Status: TaskStatusUnclaimed, ReadOnly: true}
	if got := RoutingSummary(m, s); len(got.Decisions) != 1 || got.Decisions[0].Task != task.Name {
		t.Fatal("pinned profile hid optional advice")
	}
}

func TestRoutingBoundedAndOff(t *testing.T) {
	m, s, _ := routingFixture(t, "off")
	if m.routing != nil || RoutingDetail(m, s) != nil || RoutingAdvice(m, s) != "" {
		t.Fatal("off created routing state")
	}
	l := &routingLedger{rows: map[string]routingRecord{}}
	for i := range routingLimit + 1 {
		l.upsert(routingRecord{ID: fmt.Sprint(i), Updated: time.Unix(int64(i+1), 0)})
	}
	if _, ok := l.rows["0"]; ok || len(l.rows) != routingLimit || l.dropped.Load() != 1 {
		t.Fatal("ledger did not evict oldest")
	}
}

func TestRoutingOncePerOpportunity(t *testing.T) {
	m, s, task := routingFixture(t, "suggest")
	// Simulate a poll racing a newly published generation.
	task.Generation++
	ch := make(chan string, 12)
	for range cap(ch) {
		go func() { ch <- RoutingAdvice(m, s) }()
	}
	offers := 0
	for range cap(ch) {
		if <-ch != "" {
			offers++
		}
	}
	if offers != 1 || len(RoutingSummary(m, s).Decisions) != 1 {
		t.Fatal("expected one coordinator prompt and a persistent card", offers)
	}
	m.routing.flush(time.Now())
	m.routing = newRoutingLedger(filepath.Dir(m.routing.path))
	if RoutingAdvice(m, s) != "" {
		t.Fatal("restarting reoffered the same decision")
	}
	task.Generation++
	if RoutingAdvice(m, s) == "" {
		t.Fatal("a new generation was suppressed")
	}
}

func TestRoutingReleasePlanningBeforeDependenciesResolve(t *testing.T) {
	m, s, task := routingFixture(t, "suggest")
	task.Status = TaskStatusWaitingDeps
	task.PendingDeps = []PendingTaskDep{{TaskName: "build"}}
	if RoutingAdvice(m, s) != "" {
		t.Fatal("unrelated blocked work generated advice")
	}
	task.Purpose = "Plan a cross-repo release handoff"
	s.WorkspaceURIs = []string{"/a", "/b"}
	if got := RoutingAdvice(m, s); !strings.Contains(got, "cross-repo-conductor") || task.RequiredAgent != "" || task.Status != TaskStatusWaitingDeps {
		t.Fatalf("expected optional planning advice only, got %q", got)
	}
	task.Status = TaskStatusUnclaimed
	if RoutingAdvice(m, s) != "" {
		t.Fatal("the same release plan was suggested twice")
	}
}

func TestRoutingDeclineSpecificDecision(t *testing.T) {
	m, s, first := routingFixture(t, "suggest")
	next := *first
	next.Name = "second"
	s.Tasks[next.Name] = &next
	choices := RoutingDetail(m, s).Decisions
	if len(choices) != 2 || !DeclineRouting(m, s, choices[1].ID) || DeclineRouting(m, s, choices[1].ID) {
		t.Fatal("decline should address one current optional choice")
	}
	if got := RoutingSummary(m, s).Decisions; len(got) != 1 || got[0].Task != first.Name {
		t.Fatal("decline changed the wrong suggestion")
	}
	next.RequiredAgent = choices[1].SuggestedID
	if DeclineRouting(m, s, RoutingDetail(m, s).Decisions[1].ID) {
		t.Fatal("a pin was dismissible")
	}
}
