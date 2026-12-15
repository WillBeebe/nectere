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
		if p.ID == "zero-token-gate-witness" {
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
	} {
		t.Run(tc.id, func(t *testing.T) {
			d := reg.RecommendAgent(tc.hit)
			if d.SuggestedID != tc.id || d.ReasonCode == "" || d.Reason == "" || d.Blocker != "" || !slices.Equal(d.EligibleIDs, []string{tc.id}) || len(d.CandidateIDs) != 42 || len(d.Excluded) != 41 {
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
