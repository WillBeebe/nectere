package swarm

import swarmruntime "github.com/WillBeebe/nectere/internal/swarm/runtime"

func (m *Manager) onWakeObservation(o swarmruntime.WakeObservation) {
	if o.ConversationID == "" {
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
