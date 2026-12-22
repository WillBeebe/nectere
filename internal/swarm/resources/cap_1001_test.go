package resources

import (
	"fmt"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestRootResources_DefaultSupports1001MembersPlusCoordinator(t *testing.T) {
	r := NewRootResources("swm-root", model.RecursionPolicy{}, model.TreeBudget{}, time.Unix(100, 0))
	r.RegisterExistingMember("swm-root", "conv-coord")
	res, err := r.ReserveTreeMemberSlots(1001)
	if err != nil {
		t.Fatalf("ReserveTreeMemberSlots(1001) with coordinator failed: %v", err)
	}
	for i := 0; i < 1001; i++ {
		res.Commit("swm-root", fmt.Sprintf("comlink:peer:m-%d", i+1))
	}
	if got := r.UniqueMemberCount(); got != 1002 {
		t.Fatalf("UniqueMemberCount() = %d, want 1002", got)
	}
	if _, err := r.ReserveTreeMemberSlots(model.DefaultMaxTreeMembers - 1001); err == nil {
		t.Fatalf("expected error reserving past DefaultMaxTreeMembers=%d", model.DefaultMaxTreeMembers)
	}
}
