package comlinkbridge

// Immutable projection published by the persistence owner. Session capacity
// reads it without entering p.mu, preserving persistence -> sessions lock order.
type remoteSlotView struct{ peers map[string]map[string]bool }

func (p *federationPersistence) publishRemoteSlotsLocked() {
	view := &remoteSlotView{peers: make(map[string]map[string]bool)}
	for _, r := range p.operations {
		if r.Direction != "outbound" || !remoteOperationUnresolved(r) {
			continue
		}
		key := ""
		switch r.Kind {
		case OpTaskDispatch, OpReviewRequest:
			key = r.SwarmID + ":" + r.MemberName
		case OpChildSwarmDispatch:
			key = r.SwarmID + ":child:" + r.ChildSwarmID
		default:
			continue
		}
		if view.peers[r.PeerNumber] == nil {
			view.peers[r.PeerNumber] = make(map[string]bool)
		}
		view.peers[r.PeerNumber][key] = true
	}
	p.remoteSlots.Store(view)
}
func (p *federationPersistence) retainedRemoteSlots(peer string) map[string]bool {
	if p == nil {
		return nil
	}
	view := p.remoteSlots.Load()
	if view == nil {
		return nil
	}
	return view.peers[peer]
}
