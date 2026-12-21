package extcheck

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func TestHost(t *testing.T) {
	t.Setenv("NECTERE_OPERATION_JOURNAL", "0")
	t.Setenv("NECTERE_STORE_BACKEND", "postgres")
	for _, d := range []*swarm.AgentDescriptor{nil,
		{Name: "candidate", DefaultRole: swarm.RoleWorker},
		{Name: "candidate-witness", DefaultRole: swarm.RoleVerifier},
		{Name: "candidate-planner", DefaultRole: swarm.RolePlanner},
	} {
		if err := Host(t.Context(), d); err != nil {
			t.Fatalf("%+v: %v", d, err)
		}
	}
}

func TestInvalidProfile(t *testing.T) {
	t.Setenv("NECTERE_OPERATION_JOURNAL", "0")
	for _, d := range []*swarm.AgentDescriptor{{}, {Name: "candidate", CommandSpec: &swarm.CommandSpec{Command: "bin/helper"}}} {
		if err := Host(t.Context(), d); err == nil {
			t.Fatalf("accepted %+v", d)
		}
	}
}
