package swarm

import (
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
	swarmruntime "github.com/WillBeebe/nectere/v2/internal/swarm/runtime"
)

func (m *Manager) onWakeObservation(o swarmruntime.WakeObservation) {
	if o.ConversationID == "" {
		return
	}
	if !o.Enrollment.IsZero() {
		ls, err := m.getLiveShallow(o.SwarmID)
		if err != nil || m.lockHydrated(ls) != nil {
			return
		}
		mem := ls.aggregate.Member(o.MemberName)
		if mem == nil || mem.State == MemberStateKilled || !o.Enrollment.Equal(mem.CreatedAt) || ls.aggregate.Status() != SwarmStatusActive {
			ls.mu.Unlock()
			return
		}
		id := lifecycle.MemberIdentity{Name: o.MemberName, ConversationID: o.ConversationID}
		var changed bool
		switch o.Kind {
		case swarmruntime.WakeDelivered:
			changed = ls.aggregate.ApplyWakeDelivered(lifecycle.WakeDeliveredCommand{Member: id, Seq: o.Seq, Reason: o.Reason, Now: time.Now().UTC()})
		case swarmruntime.WakeDeferred:
			changed = ls.aggregate.ApplyWakeDeferred(lifecycle.WakeDeferredCommand{Member: id, Seq: o.Seq})
		}
		if changed {
			m.markDirtyLocked(ls)
		}
		ls.mu.Unlock()
		m.onTurnLoopWakeObserved(o)
		return
	}
	switch o.Kind {
	case swarmruntime.WakeDelivered:
		m.onMemberWokenForConversation(o.SwarmID, o.MemberName, o.ConversationID, o.Seq, o.Reason)
	case swarmruntime.WakeDeferred:
		m.onWakeDeferredForConversation(o.SwarmID, o.MemberName, o.ConversationID, o.Seq, o.Reason)
	case swarmruntime.WakeRateLimited:
		m.handleMemberRateLimitForConversation(o.SwarmID, o.MemberName, o.ConversationID, o.ModelEnum)
	}
	m.onTurnLoopWakeObserved(o)
}
func (m *Manager) handleMemberRateLimit(s, mn, model string) {
	m.handleMemberRateLimitForConversation(s, mn, "", model)
}

func (m *Manager) isMemberWaitingExplicit(swarmID, memberName string) bool {
	if m == nil {
		return false
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || m.rlockHydrated(ls) != nil {
		return false
	}
	defer ls.mu.RUnlock()
	mem := ls.aggregate.Member(memberName)
	return mem != nil && mem.State != MemberStateKilled && mem.WaitingExplicit
}

func (m *Manager) onWakeDeferredForConversation(swarmID, memberName, expectedConversation string, seq uint64, _ string) {
	if m == nil || seq == 0 {
		return
	}
	ls, err := m.getLiveShallow(swarmID)
	if err != nil || m.lockHydrated(ls) != nil {
		return
	}
	defer ls.mu.Unlock()
	if ls.aggregate.Status() != SwarmStatusActive {
		return
	}
	mem := ls.aggregate.Member(memberName)
	if mem == nil || (expectedConversation != "" && mem.ConversationID != expectedConversation) {
		return
	}
	convID := nonEmpty(expectedConversation, mem.ConversationID)
	if ls.aggregate.ApplyWakeDeferred(lifecycle.WakeDeferredCommand{
		Member: lifecycle.MemberIdentity{Name: memberName, ConversationID: convID},
		Seq:    seq,
	}) {
		m.markDirtyLocked(ls)
	}
}
