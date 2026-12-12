package swarm

import (
	"github.com/WillBeebe/nectere/internal/swarm/lifecycle"
	swarmruntime "github.com/WillBeebe/nectere/internal/swarm/runtime"
	"time"
)

func (m *Manager) onWakeObservation(o swarmruntime.WakeObservation) {
	if o.ConversationID == "" {
		return
	}
	if !o.Enrollment.IsZero() {
		ls, err := m.getLive(o.SwarmID)
		if err != nil {
			return
		}
		ls.mu.Lock()
		defer ls.mu.Unlock()
		mem := ls.state.Members[o.MemberName]
		if mem == nil || mem.State == MemberStateKilled || !o.Enrollment.Equal(mem.CreatedAt) || ls.state.Status != SwarmStatusActive {
			return
		}
		id := lifecycle.MemberIdentity{Name: o.MemberName, ConversationID: o.ConversationID}
		var changed bool
		switch o.Kind {
		case swarmruntime.WakeDelivered:
			changed = ls.aggregate.ApplyWakeDelivered(ls.state, lifecycle.WakeDeliveredCommand{Member: id, Seq: o.Seq, Reason: o.Reason, Now: time.Now().UTC()})
		case swarmruntime.WakeDeferred:
			changed = lifecycle.ApplyWakeDeferred(ls.state, lifecycle.WakeDeferredCommand{Member: id, Seq: o.Seq})
		}
		if changed {
			m.markDirtyLocked(ls)
		}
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
}
func (m *Manager) handleMemberRateLimit(s, mn, model string) {
	m.handleMemberRateLimitForConversation(s, mn, "", model)
}
