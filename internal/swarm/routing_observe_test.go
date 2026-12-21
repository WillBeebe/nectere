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
	m, s, task := routingFixture(t, "observe")
	if RoutingSummary(m, s) != nil || RoutingAdvice(m, s) != "" || task.RequiredAgent != "" {
		t.Fatal("observe mode changed the prompt or assignment")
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

func TestRoutingDefaultPromotedToSuggest(t *testing.T) {
	m, s, task := routingFixture(t, "")
	if m.routing == nil || m.routing.mode != "suggest" {
		t.Fatalf("expected default mode 'suggest', got %+v", m.routing)
	}
	sum := RoutingSummary(m, s)
	if sum == nil || sum.Mode != "suggest" || len(sum.Decisions) != 1 || sum.Decisions[0].SuggestedID != "accord-stage-architect" {
		t.Fatalf("default suggest summary mismatch: %+v", sum)
	}
	advice := RoutingAdvice(m, s)
	if !strings.Contains(advice, "accord-stage-architect") || task.RequiredAgent != "" {
		t.Fatalf("expected non-mutating advice, got %q required=%q", advice, task.RequiredAgent)
	}
	if RoutingAdvice(m, s) != "" {
		t.Fatal("expected single offered prompt per decision")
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

func TestRoutingCreateTasksAndArchetypeCap(t *testing.T) {
	t.Setenv("NECTERE_SPECIALIST_ROUTING", "")
	h := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor())
	noErr(t, h.mgr.LoadAgentRegistry(filepath.Join("..", "..")), "LoadAgentRegistry")
	auto := false
	f := h.initSwarm("conv-coord-create-cap", "CreateTask Recommendation", "Verify task creation recommendation and small-swarm cap", func(r *InitSwarmRequest) {
		r.AutoDispatch = &auto
	})
	f.spawn("w1", RoleWorker, "", parked)
	f.spawn("v1", RoleVerifier, "", parked)

	// 3 active archetypes already enrolled (dag-coordinator + nexum-worker + nexum-verifier).
	// Declaring 4 tasks (<=6) should allow 1 new specialist archetype (micro-shard-scout)
	// and cap the 2nd new specialist (accord-stage-architect), while allowing reuse of micro-shard-scout
	// and preserving explicit RequiredAgent ("nexum-worker") without mutating it to micro-shard-scout.
	created, err := h.mgr.CreateTasksBatch(f.id, f.coordConv, []CreateTaskRequest{
		{Name: "t_scout_1", Purpose: "Inspect file", ReadOnly: true, ReadPaths: []string{"a.go"}},
		{Name: "t_vote_capped", Purpose: "Prepare a sealed ballot blueprint", ReadOnly: true},
		{Name: "t_scout_2", Purpose: "Inspect second file", ReadOnly: true, ReadPaths: []string{"b.go"}},
		{Name: "t_pinned", Purpose: "Inspect pinned shard", ReadOnly: true, ReadPaths: []string{"c.go"}, RequiredAgent: "nexum-worker"},
	})
	noErr(t, err, "CreateTasksBatch")
	wantEq(t, created[0].RequiredAgent, "", "t_scout_1 RequiredAgent not mutated")
	wantEq(t, created[1].RequiredAgent, "", "t_vote_capped RequiredAgent not mutated")
	wantEq(t, created[3].RequiredAgent, "nexum-worker", "explicit RequiredAgent preserved")

	snap, ok := h.mgr.GetSwarmReadOnly(f.id)
	wantTrue(t, ok, "GetSwarmReadOnly")
	detail := RoutingDetail(h.mgr, snap)
	if detail == nil || detail.Mode != "suggest" || len(detail.Decisions) != 4 || len(detail.Observations) != 4 {
		t.Fatalf("expected suggest detail with 4 decisions and 4 recorded observations at task creation, got %+v", detail)
	}
	byTask := map[string]routingChoice{}
	for _, d := range detail.Decisions {
		byTask[d.Task] = d
	}
	obsByTask := map[string]routingRecord{}
	for _, obs := range detail.Observations {
		obsByTask[obs.Task] = obs
	}
	wantEq(t, obsByTask[routingKey(f.id, "t_scout_1")].Recommendation, "micro-shard-scout", "recorded creation-time recommendation")
	wantEq(t, obsByTask[routingKey(f.id, "t_vote_capped")].Recommendation, "", "recorded creation-time cap")
	wantEq(t, byTask["t_scout_1"].SuggestedID, "micro-shard-scout", "4th archetype allowed")
	wantEq(t, byTask["t_vote_capped"].SuggestedID, "", "5th archetype capped on <=6-task swarm")
	if byTask["t_vote_capped"].Exclusions["archetype_cap"] == 0 {
		t.Fatalf("expected archetype_cap exclusion for t_vote_capped: %+v", byTask["t_vote_capped"])
	}
	wantEq(t, byTask["t_scout_2"].SuggestedID, "micro-shard-scout", "reusing active 4th archetype allowed")
	wantEq(t, byTask["t_pinned"].SuggestedID, "nexum-worker", "explicit pin preserved")

	// Adding 3 more tasks pushes total tasks to 7 (>6), lifting the small-swarm cap.
	_, err = h.mgr.CreateTasksBatch(f.id, f.coordConv, []CreateTaskRequest{
		{Name: "t5", Purpose: "Ordinary task 5"},
		{Name: "t6", Purpose: "Ordinary task 6"},
		{Name: "t7", Purpose: "Ordinary task 7"},
	})
	noErr(t, err, "expand swarm beyond 6 tasks")
	snap7, ok := h.mgr.GetSwarmReadOnly(f.id)
	wantTrue(t, ok, "GetSwarmReadOnly 7 tasks")
	detail7 := RoutingDetail(h.mgr, snap7)
	var voteSuggested string
	for _, d := range detail7.Decisions {
		if d.Task == "t_vote_capped" {
			voteSuggested = d.SuggestedID
		}
	}
	wantEq(t, voteSuggested, "accord-stage-architect", "cap lifted on >6-task swarm")
}

func TestRoutingAutoAllowZeroTokenGateWitness(t *testing.T) {
	source := filepath.Join("..", "..")
	binSrc := filepath.Join(source, "bin", "nectere-gate-witness")
	binBytes, err := os.ReadFile(binSrc)
	if err != nil {
		t.Skipf("bin/nectere-gate-witness not built in workspace: %v", err)
	}

	root := t.TempDir()
	for from, to := range map[string]string{"extensions": "extensions", "agents": "agents"} {
		noErr(t, os.CopyFS(filepath.Join(root, to), os.DirFS(filepath.Join(source, from))), "copy "+from)
	}
	lock, err := os.ReadFile(filepath.Join(source, "extensions.lock.json"))
	noErr(t, err, "read extensions.lock.json")
	noErr(t, os.WriteFile(filepath.Join(root, "extensions.lock.json"), lock, 0644), "write extensions.lock.json")
	noErr(t, os.Mkdir(filepath.Join(root, "bin"), 0755), "mkdir bin")
	noErr(t, os.WriteFile(filepath.Join(root, "bin", "nectere-gate-witness"), binBytes, 0755), "stage gate witness binary")

	t.Setenv("NECTERE_SPECIALIST_ROUTING", "")
	m := &Manager{routing: newRoutingLedger(t.TempDir())}
	noErr(t, m.LoadAgentRegistry(root), "LoadAgentRegistry staged")
	if !m.AgentRegistry().ExtensionWitnessAutoAllowed("zero-token-gate-witness") {
		t.Fatal("expected valid extensions.lock.json + matching binary to auto-allow zero-token-gate-witness")
	}

	digest := strings.Repeat("a", 64)
	taskDigest := &TaskRecord{
		Name:               "digest_check",
		Purpose:            "Verify artifact bytes",
		AcceptanceCriteria: `{"artifact_sha256":"` + digest + `"}`,
		Status:             TaskStatusUnclaimed,
		ReadOnly:           true,
	}
	taskExtra := &TaskRecord{
		Name:               "semantic_check",
		Purpose:            "Verify artifact bytes and quality",
		AcceptanceCriteria: `{"artifact_sha256":"` + digest + `","extra":true}`,
		Status:             TaskStatusUnclaimed,
		ReadOnly:           true,
	}
	s := &SwarmSnapshot{
		SwarmID: "sw-gate-auto",
		Tasks:   map[string]*TaskRecord{"digest_check": taskDigest, "semantic_check": taskExtra},
		Members: map[string]*MemberRecord{},
	}
	m.observeRouting(s, []*TaskRecord{taskDigest, taskExtra})
	sum := RoutingSummary(m, s)
	if sum == nil || len(sum.Decisions) != 1 || sum.Decisions[0].Task != "digest_check" || sum.Decisions[0].SuggestedID != "zero-token-gate-witness" {
		t.Fatalf("expected zero-token-gate-witness auto-allowed for singleDigestCriterion, got %+v", sum)
	}
	det := RoutingDetail(m, s)
	for _, d := range det.Decisions {
		if d.Task == "semantic_check" && d.SuggestedID == "zero-token-gate-witness" {
			t.Fatalf("non-single-digest criteria must NOT auto-allow zero-token-gate-witness: %+v", d)
		}
	}

	// Removing extensions.lock.json in a flat copy revokes auto-allow.
	noLockRoot := t.TempDir()
	noErr(t, os.CopyFS(filepath.Join(noLockRoot, "agents"), os.DirFS(filepath.Join(source, "agents"))), "copy agents")
	noErr(t, os.Mkdir(filepath.Join(noLockRoot, "bin"), 0755), "mkdir bin")
	noErr(t, os.WriteFile(filepath.Join(noLockRoot, "bin", "nectere-gate-witness"), binBytes, 0755), "stage binary")
	noLockReg, err := LoadAgentRegistry(filepath.Join(noLockRoot, "agents"))
	noErr(t, err, "LoadAgentRegistry without lock")
	if noLockReg.ExtensionWitnessAutoAllowed("zero-token-gate-witness") {
		t.Fatal("missing extensions.lock.json must NOT auto-allow zero-token-gate-witness")
	}
}

func TestRoutingSmallSwarmCapReportedAndDeclinedDeterminism(t *testing.T) {
	t.Run("ReportedTaskWithWorkerAndReviewRowsDoesNotPoisonNewTaskCap", func(t *testing.T) {
		t.Setenv("NECTERE_SPECIALIST_ROUTING", "")
		m := &Manager{routing: newRoutingLedger(t.TempDir())}
		noErr(t, m.LoadAgentRegistry(filepath.Join("..", "..")), "LoadAgentRegistry")

		tScout := &TaskRecord{
			Name:       "t_scout",
			Purpose:    "Inspect file",
			Status:     TaskStatusUnclaimed,
			Generation: 1,
			ReadOnly:   true,
			ReadPaths:  []string{"a.go"},
		}
		s := &SwarmSnapshot{
			SwarmID: "sw-reported-det",
			Members: map[string]*MemberRecord{
				RoleCoordinator: {Name: RoleCoordinator, Role: RoleCoordinator, Agent: "coordinator"},
				"w1":            {Name: "w1", Role: RoleWorker, Agent: "nexum-worker"},
				"v1":            {Name: "v1", Role: RoleVerifier, Agent: "nexum-verifier"},
			},
			TaskOrder: []string{"t_scout"},
			Tasks:     map[string]*TaskRecord{"t_scout": tScout},
		}
		// Stage 1: worker-stage observation records micro-shard-scout (ReviewStep=false).
		m.observeRouting(s, []*TaskRecord{tScout})

		// Stage 2: t_scout transitions to TaskStatusReported with ordinary review (no specialist).
		// Both gen-1 records (ReviewStep=false and ReviewStep=true) now coexist in l.rows.
		tScout.Status = TaskStatusReported
		m.observeRouting(s, nil)

		scoutKey := routingKey(s.SwarmID, "t_scout")
		var workerRows, reviewRows int
		m.routing.mu.Lock()
		for _, r := range m.routing.rows {
			if r.Task == scoutKey && r.Generation == 1 {
				if r.ReviewStep {
					reviewRows++
				} else {
					workerRows++
				}
			}
		}
		m.routing.mu.Unlock()
		wantTrue(t, workerRows >= 1 && reviewRows >= 1, "expected both worker-stage and review-stage gen-1 rows in ledger, got worker=%d review=%d", workerRows, reviewRows)

		// Stage 3: creating a new task on this <=6-task swarm must deterministically evaluate
		// t_scout's current reported state (not stale worker-stage micro-shard-scout) across
		// repeated runs regardless of Go map iteration order over l.rows.
		tVote := &TaskRecord{
			Name:       "t_vote",
			Purpose:    "Prepare a sealed ballot blueprint",
			Status:     TaskStatusUnclaimed,
			Generation: 1,
			ReadOnly:   true,
		}
		s.TaskOrder = append(s.TaskOrder, "t_vote")
		s.Tasks["t_vote"] = tVote

		for i := 0; i < 25; i++ {
			m.observeRouting(s, []*TaskRecord{tVote})
			det := RoutingDetail(m, s)
			if det == nil {
				t.Fatalf("iter %d: expected RoutingDetail", i)
			}
			var voteChoice routingChoice
			for _, d := range det.Decisions {
				if d.Task == "t_vote" {
					voteChoice = d
					break
				}
			}
			wantEq(t, voteChoice.SuggestedID, "accord-stage-architect", fmt.Sprintf("iter %d: routingViewFor must allow 4th archetype", i))
			m.routing.mu.Lock()
			rec, ok := m.routing.rows[voteChoice.ID]
			m.routing.mu.Unlock()
			wantTrue(t, ok, "iter %d: observeRouting must record row under exact routingViewFor ID %s", i, voteChoice.ID)
			wantEq(t, rec.Recommendation, "accord-stage-architect", fmt.Sprintf("iter %d: observeRouting must deterministically allow 4th archetype", i))
		}
	})

	t.Run("ReportedSplitVerdictCapsUntilDeclinedAndExactIDMatches", func(t *testing.T) {
		t.Setenv("NECTERE_SPECIALIST_ROUTING", "")
		m := &Manager{routing: newRoutingLedger(t.TempDir())}
		noErr(t, m.LoadAgentRegistry(filepath.Join("..", "..")), "LoadAgentRegistry")

		tDisputed := &TaskRecord{
			Name:       "t_disputed",
			Purpose:    "Inspect file",
			Status:     TaskStatusUnclaimed,
			Generation: 1,
			ReadOnly:   true,
			ReadPaths:  []string{"a.go"},
		}
		s := &SwarmSnapshot{
			SwarmID: "sw-reported-split",
			Members: map[string]*MemberRecord{
				RoleCoordinator: {Name: RoleCoordinator, Role: RoleCoordinator, Agent: "coordinator"},
				"w1":            {Name: "w1", Role: RoleWorker, Agent: "nexum-worker"},
				"v1":            {Name: "v1", Role: RoleVerifier, Agent: "nexum-verifier"},
			},
			TaskOrder: []string{"t_disputed"},
			Tasks:     map[string]*TaskRecord{"t_disputed": tDisputed},
		}
		// Seed worker-stage row (micro-shard-scout), then transition to reported split verdict (split-verdict-mediator).
		m.observeRouting(s, []*TaskRecord{tDisputed})
		tDisputed.Status = TaskStatusReported
		tDisputed.Reviews = []ReviewRecord{
			{Witness: "v1", Dissent: false},
			{Witness: "v2", Dissent: true},
		}
		m.observeRouting(s, nil)

		tVote := &TaskRecord{
			Name:       "t_vote",
			Purpose:    "Prepare a sealed ballot blueprint",
			Status:     TaskStatusUnclaimed,
			Generation: 1,
			ReadOnly:   true,
		}
		s.TaskOrder = append(s.TaskOrder, "t_vote")
		s.Tasks["t_vote"] = tVote

		for i := 0; i < 20; i++ {
			m.observeRouting(s, []*TaskRecord{tVote})
			det := RoutingDetail(m, s)
			var disputedChoice, voteChoice routingChoice
			for _, d := range det.Decisions {
				switch d.Task {
				case "t_disputed":
					disputedChoice = d
				case "t_vote":
					voteChoice = d
				}
			}
			wantEq(t, disputedChoice.SuggestedID, "split-verdict-mediator", fmt.Sprintf("iter %d: review stage recommends split-verdict-mediator", i))
			wantEq(t, voteChoice.SuggestedID, "", fmt.Sprintf("iter %d: 5th archetype capped while split-verdict-mediator active", i))
			wantTrue(t, voteChoice.Exclusions["archetype_cap"] > 0, "iter %d: expected archetype_cap exclusion", i)
			m.routing.mu.Lock()
			rec, ok := m.routing.rows[voteChoice.ID]
			m.routing.mu.Unlock()
			wantTrue(t, ok, "iter %d: capped observation recorded under exact ID", i)
			wantEq(t, rec.Recommendation, "", fmt.Sprintf("iter %d: recorded recommendation must be capped", i))
		}

		// Declining the review-stage split-verdict-mediator suggestion must free the 4th archetype slot.
		detBefore := RoutingDetail(m, s)
		var mediatorID string
		for _, d := range detBefore.Decisions {
			if d.Task == "t_disputed" {
				mediatorID = d.ID
			}
		}
		wantTrue(t, DeclineRouting(m, s, mediatorID), "DeclineRouting must accept active split-verdict-mediator recommendation")

		m.observeRouting(s, []*TaskRecord{tVote})
		detAfter := RoutingDetail(m, s)
		var voteAfter routingChoice
		for _, d := range detAfter.Decisions {
			if d.Task == "t_vote" {
				voteAfter = d
			}
		}
		wantEq(t, voteAfter.SuggestedID, "accord-stage-architect", "declining prior specialist must free 4th archetype slot")
		m.routing.mu.Lock()
		recAfter, ok := m.routing.rows[voteAfter.ID]
		m.routing.mu.Unlock()
		wantTrue(t, ok, "observeRouting after decline must record uncapped row under matching ID")
		wantEq(t, recAfter.Recommendation, "accord-stage-architect", "recorded creation-time recommendation after decline")
		wantTrue(t, DeclineRouting(m, s, voteAfter.ID), "DeclineRouting must also succeed on newly uncapped downstream recommendation")
	})

	t.Run("DeclinedOpenTaskFreesSlotForCreateTask", func(t *testing.T) {
		t.Setenv("NECTERE_SPECIALIST_ROUTING", "")
		h := newTestHarness(t, withNoLS(), withStoppedPromptSupervisor())
		noErr(t, h.mgr.LoadAgentRegistry(filepath.Join("..", "..")), "LoadAgentRegistry")
		auto := false
		f := h.initSwarm("conv-coord-decline-cap", "Decline Frees Small Swarm Cap", "Verify declined recommendation does not burn archetype slot", func(r *InitSwarmRequest) {
			r.AutoDispatch = &auto
		})
		f.spawn("w1", RoleWorker, "", parked)
		f.spawn("v1", RoleVerifier, "", parked)

		f.task("t_scout", "Inspect file", func(r *CreateTaskRequest) {
			r.ReadOnly = true
			r.ReadPaths = []string{"a.go"}
		})
		snap1, ok := h.mgr.GetSwarmReadOnly(f.id)
		wantTrue(t, ok, "GetSwarmReadOnly after t_scout")
		sum1 := RoutingSummary(h.mgr, snap1)
		if sum1 == nil || len(sum1.Decisions) != 1 || sum1.Decisions[0].SuggestedID != "micro-shard-scout" {
			t.Fatalf("expected initial micro-shard-scout suggestion, got %+v", sum1)
		}
		wantTrue(t, DeclineRouting(h.mgr, snap1, sum1.Decisions[0].ID), "DeclineRouting on t_scout")

		// Creating t_vote now must NOT have its 4th archetype slot burned by declined t_scout.
		f.task("t_vote", "Prepare a sealed ballot blueprint", func(r *CreateTaskRequest) {
			r.ReadOnly = true
		})
		snap2, ok := h.mgr.GetSwarmReadOnly(f.id)
		wantTrue(t, ok, "GetSwarmReadOnly after t_vote")
		det2 := RoutingDetail(h.mgr, snap2)
		var scoutChoice, voteChoice routingChoice
		for _, d := range det2.Decisions {
			switch d.Task {
			case "t_scout":
				scoutChoice = d
			case "t_vote":
				voteChoice = d
			}
		}
		wantTrue(t, scoutChoice.Declined, "t_scout choice must remain marked declined in detail")
		wantEq(t, voteChoice.SuggestedID, "accord-stage-architect", "t_vote must receive freed 4th archetype slot after t_scout decline")
		h.mgr.routing.mu.Lock()
		rec, ok := h.mgr.routing.rows[voteChoice.ID]
		h.mgr.routing.mu.Unlock()
		wantTrue(t, ok, "CreateTask must have recorded t_vote observation under exact ID")
		wantEq(t, rec.Recommendation, "accord-stage-architect", "CreateTask ledger row must record uncapped recommendation")
		sum2 := RoutingSummary(h.mgr, snap2)
		if sum2 == nil || len(sum2.Decisions) != 1 || sum2.Decisions[0].Task != "t_vote" || sum2.Decisions[0].SuggestedID != "accord-stage-architect" {
			t.Fatalf("RoutingSummary must surface freed t_vote recommendation, got %+v", sum2)
		}
	})
}
