package swarm

import (
	"testing"
	"time"
)

func TestWorkspaceActivityRejectsReplacedMemberObservation(t *testing.T) {
	h := newTestHarness(t, withStoppedPromptSupervisor())
	f := h.initSwarm("conv-workspace-activity", "Activity fence", "Keep late file edit activity off replacement members")
	b := workspaceBridge{manager: h.mgr}
	view, err := b.Swarm(f.id)
	noErr(t, err, "detached workspace view")
	observed := view.State.Members[RoleCoordinator]
	ls := f.live()
	now := time.Now().UTC().Add(time.Hour)
	ls.mu.Lock()
	mem := ls.aggregate.Member(RoleCoordinator)
	prior := mem.LastActiveAt
	mutateMemberForTest(ls, RoleCoordinator, func(m *MemberRecord) { m.PublicID = "replacement-public-id" })
	ls.mu.Unlock()
	if b.TouchMember(f.id, RoleCoordinator, observed.ConversationID, observed.PublicID, now) {
		t.Fatal("accepted observation from replaced public identity")
	}
	ls.mu.RLock()
	got := ls.aggregate.Member(RoleCoordinator).LastActiveAt
	ls.mu.RUnlock()
	if !got.Equal(prior) {
		t.Fatal("stale activity advanced replacement timestamp")
	}
	if !b.TouchMember(f.id, RoleCoordinator, observed.ConversationID, "replacement-public-id", now) {
		t.Fatal("rejected current observation")
	}
}
