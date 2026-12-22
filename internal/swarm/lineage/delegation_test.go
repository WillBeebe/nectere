package lineage

import (
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func signTestGrant(t *testing.T, signer nex.Identity, g model.DelegationGrant) model.DelegationGrant {
	t.Helper()
	pub, err := signer.Public()
	if err != nil {
		t.Fatalf("signer.Public: %v", err)
	}
	if g.Version == 0 {
		g.Version = 1
	}
	if g.Nonce == "" {
		g.Nonce = "0123456789abcdef0123456789abcdef"
	}
	if g.IssuedAtUTC == "" {
		g.IssuedAtUTC = time.Unix(1000, 0).UTC().Format(time.RFC3339Nano)
	}
	g.ParentAuthorityPub = pub
	g.ParentAuthority = pub.ID()
	g.SignatureHex = hex.EncodeToString(nex.Sign(signer, DelegationGrantDomain, DelegationGrantPreimage(g)))
	return g
}

func TestDetectNestedParent(t *testing.T) {
	workerA := model.ConvMembership{SwarmID: "s-a", Role: model.RoleWorker}
	workerB := model.ConvMembership{SwarmID: "s-b", Role: model.RoleWorker}
	coordA := model.ConvMembership{SwarmID: "s-root", Role: model.RoleCoordinator}

	p, nested, err := DetectNestedParent("  s-explicit ", "", nil)
	if err != nil || !nested || p != "s-explicit" {
		t.Fatalf("explicit parent: got (%q, %v, %v)", p, nested, err)
	}

	p, nested, err = DetectNestedParent("", "t1", []model.ConvMembership{workerA})
	if err != nil || !nested || p != "s-a" {
		t.Fatalf("single worker with task: got (%q, %v, %v)", p, nested, err)
	}
	if _, _, err = DetectNestedParent("", "t1", []model.ConvMembership{workerA, workerB}); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("expected ambiguous error for multiple workers with task, got %v", err)
	}
	if _, _, err = DetectNestedParent("", "t1", []model.ConvMembership{coordA}); err == nil || !strings.Contains(err.Error(), "not an active worker") {
		t.Fatalf("expected non-worker error, got %v", err)
	}

	// Coordinator without parent fields keeps idempotent root init even if also a worker.
	p, nested, err = DetectNestedParent("", "", []model.ConvMembership{coordA, workerA})
	if err != nil || nested || p != "" {
		t.Fatalf("coordinator idempotent root init: got (%q, %v, %v)", p, nested, err)
	}

	p, nested, err = DetectNestedParent("", "", []model.ConvMembership{workerA})
	if err != nil || !nested || p != "s-a" {
		t.Fatalf("auto-inferred worker parent: got (%q, %v, %v)", p, nested, err)
	}
	if _, _, err = DetectNestedParent("", "", []model.ConvMembership{workerA, workerB}); err == nil || !strings.Contains(err.Error(), "multiple swarms") {
		t.Fatalf("expected ambiguous worker error, got %v", err)
	}
	p, nested, err = DetectNestedParent("", "", nil)
	if err != nil || nested || p != "" {
		t.Fatalf("no memberships: got (%q, %v, %v)", p, nested, err)
	}
}

func TestResolveChildPolicyAndDepthGuards(t *testing.T) {
	parentPol := model.RecursionPolicy{
		MaxDepth:            4,
		MaxChildrenPerNode:  2,
		MaxActiveSwarms:     20,
		MaxTreeMembers:      100,
		MaxConcurrentActive: 50,
		MaxCostTierRank:     3,
		IdleTTLSeconds:      600,
		TTLSeconds:          300,
		AllowParallelBranch: false,
	}
	reqPol := model.RecursionPolicy{
		MaxDepth:            9,
		MaxChildrenPerNode:  10,
		MaxCostTierRank:     4,
		AllowParallelBranch: true,
	}
	got := ResolveChildPolicy(parentPol, &reqPol, 120, 90)
	if got.MaxDepth != 4 || got.MaxChildrenPerNode != 2 || got.MaxCostTierRank != 3 || got.AllowParallelBranch {
		t.Fatalf("child policy widened parent: %+v", got)
	}
	if got.IdleTTLSeconds != 120 || got.TTLSeconds != 90 {
		t.Fatalf("TTL overrides not narrowed: %+v", got)
	}

	if d, err := ValidateChildDepth(3, parentPol); err != nil || d != 4 {
		t.Fatalf("depth 3->4 failed: d=%d err=%v", d, err)
	}
	if _, err := ValidateChildDepth(4, parentPol); err == nil {
		t.Fatal("expected max_depth error at depth 4")
	}

	task := &model.TaskRecord{Name: "t1", ChildSwarmIDs: []string{"c-old", "c-live"}}
	if err := ValidateParentBranchLimit("parent", parentPol, task, 2, nil); err == nil {
		t.Fatal("expected max_children_per_node rejection")
	}
	if err := ValidateParentBranchLimit("parent", parentPol, task, 1, func(id string) bool { return id == "c-live" }); err == nil {
		t.Fatal("expected active parallel branch rejection")
	}
	if err := ValidateParentBranchLimit("parent", parentPol, task, 1, func(string) bool { return false }); err != nil {
		t.Fatalf("inactive previous child should allow replacement: %v", err)
	}
	if err := ValidateParallelBranchUncontested(task, false, func(id string) bool { return id == "c-live" }); err == nil {
		t.Fatal("expected uncontested parallel branch check to fail")
	}
	if err := ValidateParallelBranchUncontested(task, true, func(id string) bool { return id == "c-live" }); err != nil {
		t.Fatalf("parallel branch allowed should pass: %v", err)
	}
}

func TestComputeDepthDecayedMaxRank(t *testing.T) {
	if r := ComputeDepthDecayedMaxRank(0, 1, 0, 0, false, false, false); r != 3 {
		t.Fatalf("depth 0->1 default parentRank 4 decayed=%d want 3", r)
	}
	if r := ComputeDepthDecayedMaxRank(1, 2, 3, 0, false, false, false); r != 2 {
		t.Fatalf("depth 1->2 parentRank 3 decayed=%d want 2", r)
	}
	if r := ComputeDepthDecayedMaxRank(2, 3, 4, 0, false, false, false); r != 2 {
		t.Fatalf("depth 2->3 decayed=%d want 2", r)
	}
	if r := ComputeDepthDecayedMaxRank(0, 1, 4, 0, false, false, true); r != 1 {
		t.Fatalf("readOnly child decayed=%d want 1", r)
	}
	if r := ComputeDepthDecayedMaxRank(0, 1, 4, 0, true, true, false); r != 1 {
		t.Fatalf("readOnly trivial parent task decayed=%d want 1", r)
	}
	if r := ComputeDepthDecayedMaxRank(0, 1, 4, 2, false, false, false); r != 2 {
		t.Fatalf("clamped to parentMaxRank 2: got %d", r)
	}
}

func TestResolveChildPathEnvelopeAndDraft(t *testing.T) {
	env, err := ResolveChildPathEnvelope([]string{"pkg/a"}, []string{"pkg/*_test.go"}, []string{"pkg"})
	if err != nil || !slices.Equal(env, []string{"pkg/a"}) {
		t.Fatalf("narrowed envelope: env=%v err=%v", env, err)
	}
	if _, err := ResolveChildPathEnvelope([]string{"other/a"}, []string{"pkg"}, []string{"pkg"}); err == nil {
		t.Fatal("expected escaping child envelope to fail")
	}

	now := time.Unix(2000, 0).UTC()
	in := DelegationGrantDraftInput{
		RootSwarmID:      "root",
		ParentSwarmID:    "parent",
		ParentGoalID:     "goal-p",
		ParentTaskID:     "task-id",
		ParentGeneration: 3,
		DelegatePubID:    "delegate-pub",
		ChildSwarmID:     "child-1",
		Depth:            2,
		PathEnvelope:     []string{"pkg/a"},
		Policy:           DefaultRecursionPolicy(),
		Budget:           model.TreeBudget{DeadlineAtUTC: now.Add(time.Minute).Format(time.RFC3339Nano)},
		Now:              now,
	}
	draft := BuildDelegationGrantDraft(in)
	in.PathEnvelope[0] = "mutated"
	if draft.PathEnvelope[0] != "pkg/a" || draft.Version != 1 || draft.ExpiresAtUTC != in.Budget.DeadlineAtUTC {
		t.Fatalf("unexpected draft: %+v", draft)
	}
}

func TestValidateRollupParentBindingAndDelegationBinding(t *testing.T) {
	coordID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	coordPub, err := coordID.Public()
	if err != nil {
		t.Fatal(err)
	}
	workerID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	workerPub, err := workerID.Public()
	if err != nil {
		t.Fatal(err)
	}

	now := time.Unix(3000, 0).UTC()
	grant := signTestGrant(t, coordID, model.DelegationGrant{
		RootSwarmID:      "root",
		ParentSwarmID:    "root",
		ParentGoalID:     "goal-root",
		ParentTaskID:     "task-1",
		ParentGeneration: 2,
		DelegatePubID:    workerPub.ID(),
		ChildSwarmID:     "child-1",
		Depth:            1,
		PathEnvelope:     []string{"pkg"},
		Policy:           DefaultRecursionPolicy(),
		IssuedAtUTC:      now.Format(time.RFC3339Nano),
	})
	grantHash := DelegationGrantHash(grant)

	snap := &model.SwarmSnapshot{
		SwarmID:     "child-1",
		Status:      model.SwarmStatusCompleted,
		NexumGoalID: "goal-child",
		Lineage: &model.SwarmLineage{
			RootSwarmID:         "root",
			ParentSwarmID:       "root",
			ParentTaskName:      "t1",
			ParentTaskID:        "task-1",
			ParentGeneration:    2,
			DelegationGrant:     &grant,
			DelegationGrantHash: grantHash,
		},
	}
	if err := ValidateRollupParentBinding(snap, "child-1", "root", "t1", "task-1", 2); err != nil {
		t.Fatalf("valid rollup parent binding failed: %v", err)
	}
	if err := ValidateRollupParentBinding(snap, "child-1", "root", "t1", "task-1", 1); err == nil {
		t.Fatal("expected generation ceiling mismatch error")
	}
	if err := ValidateRollupParentBinding(snap, "child-1", "other-parent", "t1", "task-1", 2); err == nil {
		t.Fatal("expected parent swarm mismatch error")
	}

	plan := &nex.GoalPlan{
		Spec: nex.GoalSpec{
			ConstraintsHash: grantHash,
			Planners:        []nex.Public{workerPub},
		},
	}
	if err := VerifyDelegationBinding(&grant, nil, &coordPub, coordPub.ID(), workerPub.ID(), plan); err != nil {
		t.Fatalf("VerifyDelegationBinding valid: %v", err)
	}
	badPlan := &nex.GoalPlan{
		Spec: nex.GoalSpec{
			ConstraintsHash: "wrong-hash",
			Planners:        []nex.Public{workerPub},
		},
	}
	if err := VerifyDelegationBinding(&grant, nil, &coordPub, coordPub.ID(), workerPub.ID(), badPlan); err == nil {
		t.Fatal("expected ConstraintsHash mismatch to fail")
	}

	// Verify restart grant adoption rules.
	check := RestartGrantCheck{
		RootSwarmID:        "root",
		ParentSwarmID:      "root",
		ParentGoalID:       "goal-root",
		ChildSwarmID:       "child-1",
		ParentTaskID:       "task-1",
		FenceOwner:         workerPub.ID(),
		ExpectedGeneration: 2,
		ParentCoordPub:     &coordPub,
		CreatedAt:          now,
	}
	if err := VerifyRestartChildGrant(snap, check); err != nil {
		t.Fatalf("VerifyRestartChildGrant valid: %v", err)
	}

	// Reject stale generation, wrong fence owner, or tampered grant hash on restart.
	staleCheck := check
	staleCheck.ExpectedGeneration = 3
	if err := VerifyRestartChildGrant(snap, staleCheck); err == nil {
		t.Fatal("expected stale generation to fail restart grant check")
	}
	wrongOwner := check
	wrongOwner.FenceOwner = "replacement-worker-pub"
	if err := VerifyRestartChildGrant(snap, wrongOwner); err == nil {
		t.Fatal("expected replacement owner to fail restart grant check")
	}
	tamperedSnap := model.CloneSwarmSnapshot(snap)
	tamperedSnap.Lineage.DelegationGrantHash = "tampered-hash"
	if err := VerifyRestartChildGrant(tamperedSnap, check); err == nil {
		t.Fatal("expected tampered grant hash to fail restart grant check")
	}
	noGoalSnap := model.CloneSwarmSnapshot(snap)
	noGoalSnap.NexumGoalID = ""
	if err := VerifyRestartChildGrant(noGoalSnap, check); err == nil {
		t.Fatal("expected empty NexumGoalID to fail restart grant check")
	}
	noPubCheck := check
	noPubCheck.ParentCoordPub = nil
	if err := VerifyRestartChildGrant(snap, noPubCheck); err == nil {
		t.Fatal("expected nil ParentCoordPub to fail restart grant check")
	}
}

func TestForkTaintAndWitnessDisjointness(t *testing.T) {
	members := map[string]*model.MemberRecord{
		"a": {ConversationID: "c1", ForkSourceConvID: "c0", ForkRootConvID: "root"},
		"b": {ConversationID: "c2", ForkSourceConvID: "c1", ForkRootConvID: "root"},
		"c": {ConversationID: "c3"},
	}
	if !AreConversationsForkTainted(members, "c2", "c0") {
		t.Fatal("expected transitive fork taint between c2 and c0")
	}
	if AreConversationsForkTainted(members, "c2", "c3") {
		t.Fatal("unrelated conversation c3 must not be fork-tainted with c2")
	}

	lin := &model.SwarmLineage{
		ParentCoordConvID:   "parent-coord-conv",
		ParentCoordinatorID: "parent-coord-pub",
		LineageConvIDs:      []string{"anc-coord-conv"},
		AncestorWitnessIDs:  []string{"anc-wit-conv", "anc-wit-pub"},
		GrantChain:          []model.DelegationGrant{{DelegatePubID: "delegate-1"}},
		ParentLease:         &nex.ParentLeaseRef{ParentWorkerID: "pw-1", AncestorWorkers: []string{"aw-1"}},
	}
	if !IsBlockedAncestorWitness(lin, "anc-wit-conv", "") || !IsBlockedAncestorWitness(lin, "", "anc-wit-pub") {
		t.Fatal("expected ancestor witness conv/pub to be blocked")
	}
	if IsBlockedAncestorWitness(lin, "fresh-conv", "fresh-pub") {
		t.Fatal("fresh identity must not be blocked")
	}
	for _, tc := range []struct {
		name, wName, wPub, wConv string
		want                     bool
	}{
		{"coordinator role at depth>0", model.RoleCoordinator, "p", "c", false},
		{"child coord conv", "v1", "p", "child-coord-conv", false},
		{"child coord pub", "v1", "child-coord-pub", "c", false},
		{"ancestor coord conv", "v1", "p", "anc-coord-conv", false},
		{"grant delegate pub", "v1", "delegate-1", "c", false},
		{"parent lease ancestor worker", "v1", "aw-1", "c", false},
		{"independent verifier", "v1", "fresh-pub", "fresh-conv", true},
	} {
		got := IsLineageWitnessDisjoint(1, "child-coord-conv", "child-coord-pub", lin, tc.wName, tc.wPub, tc.wConv)
		if got != tc.want {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}
