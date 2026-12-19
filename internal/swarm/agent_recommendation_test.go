package swarm

import (
	"encoding/json"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nexum/v3/nex"
)

func TestAgentRecommendationRules(t *testing.T) {
	reg, err := LoadAgentRegistry(filepath.Join("..", "..", "agents"))
	noErr(t, err, "profiles")
	// The release binary may be absent on development machines. Simulate
	// successful staging here and independently test actual binary checks.
	for i, p := range reg.inventory {
		if p.ID == "zero-token-gate-witness" || p.ID == "brokered-verify-worker" {
			reg.inventory[i].Available = true
		}
	}
	for _, tc := range []struct {
		id        string
		hit, miss AgentFacts
	}{
		{"cross-repo-conductor", AgentFacts{PlanHandoff: true, Repositories: []string{"lib", "app"}, DependencyEdges: 1}, AgentFacts{PlanHandoff: true, Repositories: []string{"lib", "lib"}, DependencyEdges: 1}},
		{"workspace-conflict-arbiter", AgentFacts{CompetingWriters: 2, WriteConflict: true}, AgentFacts{CompetingWriters: 1, WriteConflict: true}},
		{"batch-fast-witness", AgentFacts{PendingReviews: 4, RoutineReviews: true}, AgentFacts{PendingReviews: 4, RoutineReviews: true, CriticalReview: true}},
		{"context-compactor-reducer", AgentFacts{Condense: true, InputCount: 9}, AgentFacts{Condense: true, InputCount: 8, InputBytes: 32768}},
		{"context-compactor-reducer", AgentFacts{Condense: true, InputBytes: 32769}, AgentFacts{InputBytes: 32769}},
		{"accord-stage-architect", AgentFacts{DesignVote: true}, AgentFacts{}},
		{"constitutional-invariant-guardian", AgentFacts{AuditLockedRules: true}, AgentFacts{Role: RoleVerifier}},
		{"zero-token-gate-witness", AgentFacts{ExecAllowed: true, ExactDigest: true}, AgentFacts{ExactDigest: true}},
		{"micro-shard-scout", AgentFacts{ReadOnlyTask: true, ReadPathCount: 2}, AgentFacts{ReadOnlyTask: true, ReadPathCount: 4}},
		{"micro-shard-scout", AgentFacts{ReadOnlyTask: true, TrivialTier: true, ReconShard: true}, AgentFacts{ReadOnlyTask: true, TrivialTier: true, ReconShard: true, ComplexTask: true}},
		{"brokered-verify-worker", AgentFacts{ExecAllowed: true, VerifyCommand: true}, AgentFacts{VerifyCommand: true}},
		{"brokered-verify-worker", AgentFacts{ExecAllowed: true, VerifyCommand: true}, AgentFacts{ExecAllowed: true, VerifyCommand: true, NeedsWrite: true}},
		{"speculative-hedge-racer", AgentFacts{SpeculativeHedge: true}, AgentFacts{SpeculativeHedge: true, LowBudget: true}},
		{"kv-prefix-primer", AgentFacts{ReadOnlyTask: true, PrimePrefix: true, SiblingWorkers: 4}, AgentFacts{ReadOnlyTask: true, PrimePrefix: true, SiblingWorkers: 3}},
		{"kv-prefix-primer", AgentFacts{ReadOnlyTask: true, DownstreamWorkers: 4}, AgentFacts{ReadOnlyTask: true, DownstreamWorkers: 4, Role: RoleVerifier}},
		{"split-verdict-mediator", AgentFacts{Role: RoleVerifier, SplitVerdict: true}, AgentFacts{Role: RoleVerifier}},
		{"split-verdict-mediator", AgentFacts{Role: RoleVerifier, ReworkExhausted: true}, AgentFacts{Role: RoleVerifier, ReworkExhausted: true, IndependenceBlocked: true}},
	} {
		t.Run(tc.id, func(t *testing.T) {
			d := reg.RecommendAgent(tc.hit)
			if d.SuggestedID != tc.id || d.ReasonCode == "" || d.Reason == "" || d.Blocker != "" || !slices.Equal(d.EligibleIDs, []string{tc.id}) || len(d.CandidateIDs) != 43 || len(d.Excluded) != 42 {
				t.Fatalf("bad match %+v", d)
			}
			if !reflect.DeepEqual(d, reg.RecommendAgent(tc.hit)) {
				t.Fatal("unstable decision")
			}
			if miss := reg.RecommendAgent(tc.miss); miss.SuggestedID != "" || miss.Blocker != "" {
				t.Fatalf("false positive %+v", miss)
			}
			hit := tc.hit
			hit.Declined = map[string]string{tc.id: d.ReasonCode}
			if !hit.AuditLockedRules {
				wantEq(t, reg.RecommendAgent(hit).Excluded[tc.id], "declined", "decline suppresses repeated reason")
			}
		})
	}
}

func TestAgentRecommendationConstraints(t *testing.T) {
	reg, err := LoadAgentRegistry(filepath.Join("..", "..", "agents"))
	noErr(t, err, "profiles")
	for _, tc := range []struct {
		f    AgentFacts
		code string
	}{
		{AgentFacts{RequiredAgent: "nonexistent"}, "missing"},
		{AgentFacts{RequiredAgent: "nexum-worker", ExplicitAgent: "nexum-verifier"}, "conflict"},
		{AgentFacts{ExplicitAgent: "nexum-worker", Role: RoleVerifier}, "role"},
		{AgentFacts{ExplicitAgent: "nexum-verifier", IndependenceBlocked: true}, "independence"},
		{AgentFacts{ExplicitAgent: "workspace-conflict-arbiter", NeedsWrite: true}, "read_only"},
		{AgentFacts{ExplicitAgent: "nexum-worker", CapabilityTags: []string{"verify_run"}}, "capabilities"},
		{AgentFacts{ExplicitAgent: "nexum-worker", Denied: map[string]string{"nexum-worker": "sensitive internal policy"}}, "policy"},
		{AgentFacts{AuditLockedRules: true, IndependenceBlocked: true}, "independence"},
	} {
		d := reg.RecommendAgent(tc.f)
		if d.ReasonCode != tc.code || d.Blocker == "" || d.SuggestedID != "" || len(d.EligibleIDs) != 0 {
			t.Fatalf("wanted %s, got %+v", tc.code, d)
		}
	}
	d := reg.RecommendAgent(AgentFacts{ExplicitAgent: "external-ci-incident-responder", DesignVote: true})
	wantEq(t, d.SuggestedID, "external-ci-incident-responder", "honor explicit manual specialist")
	d = reg.RecommendAgent(AgentFacts{DesignVote: true, Condense: true, InputCount: 10})
	wantEq(t, d.SuggestedID, "context-compactor-reducer", "corroborated signals outrank a single weak signal")
	d = reg.RecommendAgent(AgentFacts{Condense: true, InputCount: 10, RoutineReviews: true, PendingReviews: 5})
	if d.ReasonCode != "ambiguous" || d.SuggestedID != "" || len(d.EligibleIDs) != 2 {
		t.Fatalf("ambiguous %+v", d)
	}
}

func TestAgentSnapshotEvidence(t *testing.T) {
	task := &TaskRecord{Purpose: "Plan a release handoff across repositories", ReadOnly: true, PendingDeps: []PendingTaskDep{{TaskName: "producer", Slot: "out"}}}
	s := &SwarmSnapshot{WorkspaceURIs: []string{"file:///private/a", "file:///private/b"}, Tasks: map[string]*TaskRecord{
		"producer": {Artifacts: map[string]nex.ArtifactRef{"out": {Size: 32769}}},
	}}
	f := RecommendForSnapshot(s, task)
	if !f.PlanHandoff || len(f.Repositories) != 2 || f.DependencyEdges != 1 {
		t.Fatalf("handoff %+v", f)
	}
	b, _ := json.Marshal(f)
	if strings.Contains(string(b), "private") || strings.Contains(string(b), "release") {
		t.Fatalf("leaked private facts %s", b)
	}
	task.Purpose = "Summarize upstream results"
	f = RecommendForSnapshot(s, task)
	if !f.Condense || f.InputBytes != 32769 {
		t.Fatalf("artifacts %+v", f)
	}
	task.Purpose = "Do not design a formal vote"
	if RecommendForSnapshot(s, task).DesignVote {
		t.Fatal("negated request treated as an instruction")
	}
	task.Purpose = "Audit locked rules"
	f = RecommendForSnapshot(s, task)
	if !f.AuditRequested || f.AuditLockedRules {
		t.Fatal("prose must not impose policy")
	}
	hash := strings.Repeat("a", 64)
	task.AcceptanceCriteria = `{"artifact_sha256":"` + hash + `"}`
	f = RecommendForSnapshot(s, task)
	if !f.ExactDigest || f.ExecAllowed {
		t.Fatal("digest is not execution consent")
	}
	for _, criteria := range []string{`{"artifact_sha256":"bad"}`, `{"artifact_sha256":"` + hash + `","extra":true}`, `{"artifact_sha256":"` + hash + `","artifact_sha256":"` + hash + `"}`} {
		if singleDigestCriterion(criteria) {
			t.Fatalf("accepted %q", criteria)
		}
	}
}

func TestAgentReviewQueue(t *testing.T) {
	s := &SwarmSnapshot{Tasks: map[string]*TaskRecord{}}
	for _, name := range []string{"a", "b", "c", "d"} {
		s.Tasks[name] = &TaskRecord{Name: name, Status: TaskStatusReported, CostTier: CostTierStandard, RequiredAgent: "nexum-worker", OwnedPaths: []string{"file"}}
	}
	task := s.Tasks["a"]
	f := RecommendForSnapshot(s, task)
	if f.Role != RoleVerifier || f.RequiredAgent != "" || f.NeedsWrite || f.PendingReviews != 4 || !f.RoutineReviews {
		t.Fatalf("review %+v", f)
	}
	s.Tasks["b"].Purpose = "Review cryptographic implementation"
	if !RecommendForSnapshot(s, task).CriticalReview {
		t.Fatal("sensitive batch allowed")
	}
	task.RequiredWitnesses = []string{"pinned-reviewer"}
	if !RecommendForSnapshot(s, task).IndependenceBlocked {
		t.Fatal("offered to replace pinned witness")
	}
}

func TestAgentLiveConflict(t *testing.T) {
	m := &Manager{pathIndex: newPathLeaseIndex()}
	s := &SwarmSnapshot{SwarmID: "local", WorkspaceURIs: []string{"file:///repo"}}
	task := &TaskRecord{Name: "writer", OwnedPaths: []string{"src/common.go"}, Status: TaskStatusUnclaimed}
	c, err := m.pathIndex.TryAcquire(s.WorkspaceURIs, pathLeaseRequest{RootSwarmID: "peer", SwarmID: "peer", TaskName: "owner", OwnedPaths: task.OwnedPaths})
	if c != nil || err != nil {
		t.Fatalf("acquire %v %v", c, err)
	}
	f := RecommendForSnapshot(s, task)
	before := m.pathIndex.Epoch()
	m.EnrichAgentFacts(s, task, &f)
	if !f.WriteConflict || f.CompetingWriters != 2 || m.pathIndex.Epoch() != before {
		t.Fatalf("lease evidence %+v", f)
	}
	task.ReadOnly = true
	f = RecommendForSnapshot(s, task)
	m.EnrichAgentFacts(s, task, &f)
	if f.WriteConflict {
		t.Fatal("reader treated as competing writer")
	}
}

func TestAgentSnapshotConstraints(t *testing.T) {
	task := &TaskRecord{Name: "vote", Purpose: "Compile a sealed ballot blueprint with veto guards. Do not vote.", ReadOnly: true}
	s := &SwarmSnapshot{Recursion: &RecursionPolicy{MaxCostTierRank: 1}, Lineage: &SwarmLineage{PathEnvelope: []string{"src"}}}
	f := RecommendForSnapshot(s, task)
	if !f.DesignVote || f.MaxCostTierRank != 1 {
		t.Fatalf("missing design evidence or ceiling %+v", f)
	}
	reg := NewAgentRegistryFromDescriptors([]AgentDescriptor{{Name: "accord-stage-architect", ReadOnly: true, QuotaClass: QuotaClassComplex}})
	wantEq(t, reg.RecommendAgent(f).Excluded["accord-stage-architect"], "cost_ceiling", "quota cap")
	task.ReadOnly = false
	task.OwnedPaths = []string{"outside/file.go"}
	f = RecommendForSnapshot(s, task)
	if !f.PathScopeBlocked {
		t.Fatal("escaped delegated envelope")
	}
	wantEq(t, reg.RecommendAgent(f).Excluded["accord-stage-architect"], "path_scope", "path envelope")
}

func TestAgentRecommendationSpecialistSnapshotsAndSmallSwarmCap(t *testing.T) {
	reg, err := LoadAgentRegistry(filepath.Join("..", "..", "agents"))
	noErr(t, err, "profiles")
	for i, p := range reg.inventory {
		if p.ID == "brokered-verify-worker" || p.ID == "zero-token-gate-witness" {
			reg.inventory[i].Available = true
		}
	}

	// 1. micro-shard-scout: <=3 read_paths or trivial recon vs >3 read_paths.
	scoutTask := &TaskRecord{Name: "map_cfg", Purpose: "Inspect config files", ReadOnly: true, ReadPaths: []string{"a.go", "b.go"}}
	wantEq(t, reg.RecommendAgent(RecommendForSnapshot(nil, scoutTask)).SuggestedID, "micro-shard-scout", "scout <=3 read_paths")
	scoutTooWide := &TaskRecord{Name: "map_cfg", Purpose: "Inspect config files", ReadOnly: true, ReadPaths: []string{"a.go", "b.go", "c.go", "d.go"}}
	wantEq(t, reg.RecommendAgent(RecommendForSnapshot(nil, scoutTooWide)).SuggestedID, "", "scout >3 read_paths excluded")

	// 2. brokered-verify-worker: allowlisted verify command vs mutating edit.
	verifyTask := &TaskRecord{Name: "verify_unit", Purpose: `Run {"argv":["go","test","./internal/swarm"]}`, CapabilityTags: []string{"verify_run"}}
	vf := RecommendForSnapshot(nil, verifyTask)
	vf.ExecAllowed = true
	wantEq(t, reg.RecommendAgent(vf).SuggestedID, "brokered-verify-worker", "brokered verify worker")
	verifyEdit := &TaskRecord{Name: "verify_unit", Purpose: `Run {"argv":["go","test","./internal/swarm"]}`, OwnedPaths: []string{"pkg/a.go"}}
	vef := RecommendForSnapshot(nil, verifyEdit)
	vef.ExecAllowed = true
	wantEq(t, reg.RecommendAgent(vef).SuggestedID, "", "mutating task must not route to brokered-verify-worker")

	// 3. speculative-hedge-racer: critical straggler vs low budget (<25% remaining).
	hedgeTask := &TaskRecord{Name: "critical_race", Purpose: "Fix critical-path straggler", CostTier: CostTierCritical, SpeculativeGroup: "sg-1"}
	wantEq(t, reg.RecommendAgent(RecommendForSnapshot(&SwarmSnapshot{Budget: &TreeBudget{MaxTokens: 1000, UsedTokens: 500}}, hedgeTask)).SuggestedID, "speculative-hedge-racer", "hedge with budget >=25%")
	wantEq(t, reg.RecommendAgent(RecommendForSnapshot(&SwarmSnapshot{Budget: &TreeBudget{MaxTokens: 1000, UsedTokens: 800}}, hedgeTask)).SuggestedID, "", "hedge disabled when budget <25%")

	// 4. kv-prefix-primer: read-only shared context with >=4 workers vs <4 or verifier role.
	primeSnap := &SwarmSnapshot{
		Tasks: map[string]*TaskRecord{
			"prime": {Name: "prime", Purpose: "Warm shared context for workers", ReadOnly: true},
			"w1":    {Name: "w1", PendingDeps: []PendingTaskDep{{TaskName: "prime"}}},
			"w2":    {Name: "w2", PendingDeps: []PendingTaskDep{{TaskName: "prime"}}},
			"w3":    {Name: "w3", PendingDeps: []PendingTaskDep{{TaskName: "prime"}}},
			"w4":    {Name: "w4", PendingDeps: []PendingTaskDep{{TaskName: "prime"}}},
		},
	}
	wantEq(t, reg.RecommendAgent(RecommendForSnapshot(primeSnap, primeSnap.Tasks["prime"])).SuggestedID, "kv-prefix-primer", "kv-prefix-primer >=4 downstream")
	delete(primeSnap.Tasks, "w4")
	wantEq(t, reg.RecommendAgent(RecommendForSnapshot(primeSnap, primeSnap.Tasks["prime"])).SuggestedID, "", "kv-prefix-primer <4 downstream")

	// 5. split-verdict-mediator: split witness reviews or rework exhaustion.
	splitTask := &TaskRecord{
		Name:   "t_split",
		Status: TaskStatusReported,
		Reviews: []ReviewRecord{
			{Witness: "v1", Dissent: false},
			{Witness: "v2", Dissent: true},
		},
	}
	wantEq(t, reg.RecommendAgent(RecommendForSnapshot(&SwarmSnapshot{Tasks: map[string]*TaskRecord{"t_split": splitTask}}, splitTask)).SuggestedID, "split-verdict-mediator", "split verdict mediator")
	reworkTask := &TaskRecord{Name: "t_rework", Status: TaskStatusReported, CodeReworkCount: 3}
	wantEq(t, reg.RecommendAgent(RecommendForSnapshot(&SwarmSnapshot{MaxAutoRework: 3, Tasks: map[string]*TaskRecord{"t_rework": reworkTask}}, reworkTask)).SuggestedID, "split-verdict-mediator", "rework exhausted mediator")

	// 6. Small-swarm <=4 archetype cap on <=6-task swarms vs uncapped on >6-task swarms.
	smallSnap := &SwarmSnapshot{
		Members: map[string]*MemberRecord{
			RoleCoordinator: {Name: RoleCoordinator, Role: RoleCoordinator, Agent: "coordinator"},
			"w1":            {Name: "w1", Role: RoleWorker, Agent: "nexum-worker"},
			"v1":            {Name: "v1", Role: RoleVerifier, Agent: "nexum-verifier"},
			"scout1":        {Name: "scout1", Role: RoleWorker, Agent: "micro-shard-scout"},
		},
		Tasks: map[string]*TaskRecord{
			"t1": {Name: "t1", Purpose: "Inspect file", ReadOnly: true, ReadPaths: []string{"a.go"}},
			"t2": {Name: "t2", Purpose: "Compile a sealed ballot blueprint", ReadOnly: true},
		},
	}
	// Already at 4 archetypes: reusing micro-shard-scout is allowed, adding accord-stage-architect is capped.
	wantEq(t, reg.RecommendAgent(RecommendForSnapshot(smallSnap, smallSnap.Tasks["t1"])).SuggestedID, "micro-shard-scout", "reuse active 4th archetype")
	cappedDec := reg.RecommendAgent(RecommendForSnapshot(smallSnap, smallSnap.Tasks["t2"]))
	wantEq(t, cappedDec.SuggestedID, "", "5th archetype blocked on <=6-task swarm")
	wantEq(t, cappedDec.Excluded["accord-stage-architect"], "archetype_cap", "archetype_cap exclusion recorded")
	// Explicit RequiredAgent is never blocked by the small-swarm cap.
	smallSnap.Tasks["t2"].RequiredAgent = "accord-stage-architect"
	wantEq(t, reg.RecommendAgent(RecommendForSnapshot(smallSnap, smallSnap.Tasks["t2"])).SuggestedID, "accord-stage-architect", "explicit required_agent bypasses cap")
	smallSnap.Tasks["t2"].RequiredAgent = ""
	// Expanding beyond 6 tasks lifts the small-swarm cap.
	for _, name := range []string{"t3", "t4", "t5", "t6", "t7"} {
		smallSnap.Tasks[name] = &TaskRecord{Name: name, Purpose: "Ordinary task"}
	}
	wantEq(t, reg.RecommendAgent(RecommendForSnapshot(smallSnap, smallSnap.Tasks["t2"])).SuggestedID, "accord-stage-architect", ">6 tasks lifts small-swarm cap")
}
