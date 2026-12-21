package swarm

import (
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	swarmruntime "github.com/WillBeebe/nectere/internal/swarm/runtime"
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
