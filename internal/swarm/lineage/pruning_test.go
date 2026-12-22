package lineage

import (
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestOrderByDepthDesc(t *testing.T) {
	type node struct {
		id    string
		depth int
	}
	items := []node{
		{id: "root", depth: 0},
		{id: "c1", depth: 1},
		{id: "g1", depth: 2},
		{id: "c2", depth: 1},
	}
	OrderByDepthDesc(items, func(n node) int { return n.depth }, func(n node) string { return n.id })
	got := []string{items[0].id, items[1].id, items[2].id, items[3].id}
	want := []string{"g1", "c2", "c1", "root"}
	if !slices.Equal(got, want) {
		t.Fatalf("order=%v want %v", got, want)
	}
}

func TestEvaluateChildTTLExpiration(t *testing.T) {
	now := time.Unix(5000, 0).UTC()
	dlPast := now.Add(-time.Second).Format(time.RFC3339Nano)
	dlFuture := now.Add(time.Minute).Format(time.RFC3339Nano)

	// Hard deadline takes precedence over idle check.
	idleCalled := false
	reason, expired := EvaluateChildTTLExpiration(dlPast, 60, now, func(time.Duration) bool {
		idleCalled = true
		return true
	})
	if !expired || reason != "ttl_expired" || idleCalled {
		t.Fatalf("hard deadline: reason=%q expired=%v idleCalled=%v", reason, expired, idleCalled)
	}

	// Future hard deadline falls through to idle TTL check.
	var gotDur time.Duration
	reason, expired = EvaluateChildTTLExpiration(dlFuture, 90, now, func(d time.Duration) bool {
		gotDur = d
		return true
	})
	if !expired || reason != "idle_ttl_expired" || gotDur != 90*time.Second {
		t.Fatalf("idle ttl: reason=%q expired=%v dur=%v", reason, expired, gotDur)
	}

	// Neither expired.
	reason, expired = EvaluateChildTTLExpiration(dlFuture, 90, now, func(time.Duration) bool { return false })
	if expired || reason != "" {
		t.Fatalf("not expired: reason=%q expired=%v", reason, expired)
	}
}

func TestIsPurelyAdmissionQueued(t *testing.T) {
	if IsPurelyAdmissionQueued(AdmissionQueueState{HasActiveTask: true, HasQueuedTask: true}) {
		t.Fatal("active task cannot be purely admission-queued")
	}
	if !IsPurelyAdmissionQueued(AdmissionQueueState{HasQueuedTask: true}) {
		t.Fatal("waiting_gate/waiting_paths task should pause idle TTL")
	}
	if !IsPurelyAdmissionQueued(AdmissionQueueState{HasReadyUnclaimed: true, TreeAtConcurrentCap: true, HasIdleComlinkWorker: true}) {
		t.Fatal("tree concurrency cap blocks even with idle comlink worker")
	}
	if IsPurelyAdmissionQueued(AdmissionQueueState{HasReadyUnclaimed: true, HasIdleComlinkWorker: true, LocalAtActiveCap: true, QuotaConstrained: true}) {
		t.Fatal("idle comlink worker bypasses local active and local quota caps")
	}
	if !IsPurelyAdmissionQueued(AdmissionQueueState{HasReadyUnclaimed: true, LocalAtActiveCap: true}) {
		t.Fatal("local active cap should pause idle TTL")
	}
	if !IsPurelyAdmissionQueued(AdmissionQueueState{HasReadyUnclaimed: true, BucketHasWaiters: true}) {
		t.Fatal("bucket waiters should pause idle TTL")
	}
	if IsPurelyAdmissionQueued(AdmissionQueueState{HasReadyUnclaimed: true}) {
		t.Fatal("unblocked ready task must not pause idle TTL")
	}
}

func TestPlanPruneTeardownAndOpenTasks(t *testing.T) {
	snap := &model.SwarmSnapshot{
		SwarmID:   "child-1",
		TaskOrder: []string{"t-active", "t-reported", "t-accepted", "t-unclaimed"},
		Lineage: &model.SwarmLineage{
			ParentSwarmID:       "parent-1",
			ParentTaskName:      "p-task",
			ParentMember:        "w1",
			VerifierPoolSwarmID: "root-pool",
		},
		Members: map[string]*model.MemberRecord{
			model.RoleCoordinator: {Name: model.RoleCoordinator, Role: model.RoleCoordinator, ConversationID: "coord-conv"},
			"w-owned":             {Name: "w-owned", Role: model.RoleWorker, State: model.MemberStateWorking, ConversationID: "owned-conv"},
			"w-killed":            {Name: "w-killed", Role: model.RoleWorker, State: model.MemberStateKilled, ConversationID: "killed-conv"},
			"v-inherited":         {Name: "v-inherited", Role: model.RoleVerifier, State: model.MemberStateWaiting, ConversationID: "ver-conv", Inherited: true},
			"v-shared":            {Name: "v-shared", Role: model.RoleVerifier, State: model.MemberStateWaiting, ConversationID: "shared-conv"},
		},
		Tasks: map[string]*model.TaskRecord{
			"t-active": {
				Name:              "t-active",
				Status:            model.TaskStatusActive,
				Lease:             &nex.TaskLease{TaskID: "1", Generation: 1},
				RequiredWitnesses: []string{"v-inherited", "v-shared"},
			},
			"t-reported": {
				Name:              "t-reported",
				Status:            model.TaskStatusReported,
				Lease:             &nex.TaskLease{TaskID: "2", Generation: 1},
				RequiredWitnesses: []string{"v-inherited", "v-shared"},
				Reviews:           []model.ReviewRecord{{Witness: "v-shared"}},
			},
			"t-accepted":  {Name: "t-accepted", Status: model.TaskStatusAccepted},
			"t-unclaimed": {Name: "t-unclaimed", Status: model.TaskStatusUnclaimed},
		},
	}

	open := SelectOpenTasksForPartialClose(snap)
	if !slices.Equal(open, []string{"t-active", "t-reported"}) {
		t.Fatalf("open partial tasks=%v", open)
	}

	plan := PlanPruneTeardown(snap, map[string]bool{"shared-conv": true})
	if plan.AcceptedTasks != 1 || plan.ParentSwarmID != "parent-1" || plan.ParentTaskName != "p-task" || plan.VerifierPoolSwarmID != "root-pool" {
		t.Fatalf("unexpected plan header: %+v", plan)
	}
	if len(plan.OwnedMembers) != 1 || plan.OwnedMembers[0].Name != "w-owned" {
		t.Fatalf("owned members=%+v", plan.OwnedMembers)
	}
	// Detached check: mutating owned member must not mutate snapshot.
	plan.OwnedMembers[0].State = model.MemberStateKilled
	if snap.Members["w-owned"].State != model.MemberStateWorking {
		t.Fatal("PlanPruneTeardown aliased snapshot MemberRecord")
	}
	if len(plan.SharedVerifierReleases) != 2 ||
		plan.SharedVerifierReleases[0] != (SharedVerifierRelease{Name: "v-inherited", InFlightDelta: 2}) ||
		plan.SharedVerifierReleases[1] != (SharedVerifierRelease{Name: "v-shared", InFlightDelta: 1}) {
		t.Fatalf("shared verifier releases=%+v", plan.SharedVerifierReleases)
	}
	if len(plan.AllConvIDs) != 5 {
		t.Fatalf("expected all 5 member convIDs, got %v", plan.AllConvIDs)
	}
}

func TestResolveMultiSwarmWakeMode(t *testing.T) {
	childCoord := model.ConvMembership{SwarmID: "s1", Depth: 1, Role: model.RoleCoordinator}
	parentWorker := model.ConvMembership{SwarmID: "s0", Depth: 0, Role: model.RoleWorker}
	rootCoord := model.ConvMembership{SwarmID: "s0", Depth: 0, Role: model.RoleCoordinator}

	if got := ResolveMultiSwarmWakeMode(childCoord, true, model.WakeModeAny); got != model.WakeModeEvents {
		t.Fatalf("dual-enrolled child coord got %q want events", got)
	}
	if got := ResolveMultiSwarmWakeMode(parentWorker, true, model.WakeModeAny); got != model.WakeModeMentions {
		t.Fatalf("dual-enrolled parent worker got %q want mentions", got)
	}
	if got := ResolveMultiSwarmWakeMode(rootCoord, false, ""); got != model.WakeModeEvents {
		t.Fatalf("root coord default got %q want events", got)
	}
	if got := ResolveMultiSwarmWakeMode(parentWorker, false, model.WakeModeAny); got != model.WakeModeAny {
		t.Fatalf("explicit override got %q want any", got)
	}
}
