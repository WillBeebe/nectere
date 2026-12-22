package engine

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestRoleForNodeWithRegistry_AttenuatedSubRolesAndQuotaClass(t *testing.T) {
	reg := swarm.NewAgentRegistryFromDescriptors([]swarm.AgentDescriptor{
		{
			Name:        "custom-arbiter",
			DefaultRole: swarm.RoleBroker,
			QuotaClass:  swarm.QuotaClassStandard,
		},
		{
			Name:        "zero-gate-witness",
			DefaultRole: swarm.RoleVerifier,
			QuotaClass:  swarm.QuotaClassZeroToken,
			CommandSpec: &swarm.CommandSpec{Command: "nectere-gate-witness"},
		},
		{
			Name:        "custom-healer-x",
			DefaultRole: swarm.RoleHealer,
			QuotaClass:  swarm.QuotaClassTrivial,
		},
	})

	cases := []struct {
		agent    string
		wantRole string
	}{
		{"custom-arbiter", swarm.RoleBroker},
		{"zero-gate-witness", swarm.RoleVerifier},
		{"custom-healer-x", swarm.RoleHealer},
		{"nexum-verifier", swarm.RoleVerifier},
		{"dag-coordinator", swarm.RoleCoordinator},
		{"accord-stage-architect", swarm.RoleAccordCompiler},
		{"sandbox-hw-executor", swarm.RoleActuator},
		{"worktree-merge-train", swarm.RoleOperator},
		{"nexum-worker", swarm.RoleWorker},
	}
	for _, tc := range cases {
		got := roleForNodeWithRegistry(schema.NodeSpec{ID: "n1", Agent: tc.agent}, reg)
		if got != tc.wantRole {
			t.Fatalf("roleForNodeWithRegistry(%q) = %q, want %q", tc.agent, got, tc.wantRole)
		}
	}

	// Verify Manager.roleForNode and Manager.quotaClassForNode read from attached swarm.Manager.
	dir := t.TempDir()
	engMgr, err := NewManager(nil, dir)
	if err != nil {
		t.Fatal(err)
	}
	swMgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swMgr.Close()
	swMgr.SetAgentRegistry(reg)
	engMgr.SetSwarmManager(swMgr)

	if got := engMgr.roleForNode(schema.NodeSpec{Agent: "custom-arbiter"}); got != swarm.RoleBroker {
		t.Fatalf("engMgr.roleForNode(custom-arbiter) = %q, want %q", got, swarm.RoleBroker)
	}
	if got := engMgr.quotaClassForNode(schema.NodeSpec{Agent: "zero-gate-witness"}); got != swarm.QuotaClassZeroToken {
		t.Fatalf("engMgr.quotaClassForNode(zero-gate-witness) = %q, want %q", got, swarm.QuotaClassZeroToken)
	}
}
