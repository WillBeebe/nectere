package swarm

import (
	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/swarm/workspace"
	"time"
)

type workspaceBus struct{ *workspace.Coordinator }

func newWorkspaceBus(m *Manager) *workspaceBus {
	b := workspaceBridge{manager: m}
	return &workspaceBus{workspace.NewCoordinator(m.pluginDataDir, m.nowForLineage, m.pathIndex, m.wt, b, b, b, b, b)}
}
func (b *workspaceBus) close() {
	if b != nil {
		b.Coordinator.Close()
	}
}
func (b *workspaceBus) touchMemberActivityAtomic(swarm, member, conv string, now time.Time) {
	if b != nil {
		b.TouchMemberActivity(swarm, member, conv, now)
	}
}
func (m *Manager) workspaceCoordinator() *workspace.Coordinator {
	if m == nil || m.wsBus == nil {
		return nil
	}
	return m.wsBus.Coordinator
}

type workspaceBridge struct{ manager *Manager }

func (b workspaceBridge) Swarm(id string) (*workspace.SwarmView, error) {
	ls, err := b.manager.getLiveShallow(id)
	if err != nil {
		return nil, err
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	return &workspace.SwarmView{ID: ls.swarmID, Depth: ls.depth, Active: ls.active.Load(), State: model.CloneSwarmSnapshot(ls.state)}, nil
}
func (b workspaceBridge) Swarms() []*workspace.SwarmView {
	b.manager.mu.RLock()
	ids := make([]string, 0, len(b.manager.swarms))
	for id := range b.manager.swarms {
		ids = append(ids, id)
	}
	b.manager.mu.RUnlock()
	out := make([]*workspace.SwarmView, 0, len(ids))
	for _, id := range ids {
		if v, err := b.Swarm(id); err == nil && v != nil {
			out = append(out, v)
		}
	}
	return out
}
func (b workspaceBridge) MembershipsForConversation(conv string) []model.ConvMembership {
	return b.manager.MembershipsForConversation(conv)
}
func (b workspaceBridge) SwarmIDForConversation(conv string) (string, bool) {
	return b.manager.SwarmIDForConversation(conv)
}
func (b workspaceBridge) Blackboard(id string, kinds []string) []model.BlackboardEntry {
	ls, err := b.manager.getLiveShallow(id)
	if err != nil {
		return nil
	}
	bb, err := ls.getOrInitBlackboard()
	if err != nil || bb == nil {
		return nil
	}
	return bb.SnapshotForKinds(kinds...)
}
func (b workspaceBridge) TouchMember(swarm, member, expectedConversationID, expectedPublicID string, now time.Time) bool {
	ls, err := b.manager.getLiveShallow(swarm)
	if err != nil {
		return false
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	if ls.state == nil || ls.state.Status != SwarmStatusActive || !ls.active.Load() {
		return false
	}
	mem := ls.state.Members[member]
	if mem == nil || mem.State == MemberStateKilled || mem.ConversationID != expectedConversationID || mem.PublicID != expectedPublicID {
		return false
	}
	if now.After(mem.LastActiveAt) {
		mem.LastActiveAt = now
	}
	return true
}

func (b workspaceBridge) DeliverSolo(w workspace.WakeIntent) {
	if b.manager.waker != nil {
		b.manager.waker.ScheduleEvent(wakeRequest{swarmID: w.SwarmID, memberName: w.MemberName, convID: w.ConvID, seq: w.Seq, reason: w.Reason, actionPrompt: w.ActionPrompt, urgentPeer: w.UrgentPeer})
	}
}
func (b workspaceBridge) WakeEnabled() bool { return b.manager.waker != nil }
func (b workspaceBridge) WakeLimits() (int, time.Duration) {
	b.manager.mu.RLock()
	defer b.manager.mu.RUnlock()
	return b.manager.peerWakeCap, b.manager.peerWakeWindow
}
func (b workspaceBridge) Changed(id string, seq uint64) { b.manager.notifyChange(id, seq) }
func (b workspaceBridge) LeaseChanged(ws, session string) {
	b.manager.scheduleWorkspaceLeaseBroadcast(ws, session)
}
func (b workspaceBridge) Publisher() workspace.MeshPublisher {
	if b.manager.closing.Load() {
		return nil
	}
	return b.manager.getWorkspaceMeshDispatcher()
}
