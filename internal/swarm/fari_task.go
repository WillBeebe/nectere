package swarm

import "slices"

// A task conversation lives only for the current lease or outstanding
// review. Re-check the authoritative task even when the peer is still online.
func (ls *liveSwarm) validFariTaskLocked(s RemoteFariSession) bool {
	if !s.TaskWorker {
		return true
	}
	t := ls.aggregate.Task(s.TaskName)
	if t == nil || t.TaskID != s.TaskID || t.Generation != s.Generation || s.SwarmID != ls.swarmID {
		return false
	}
	if s.Review {
		return (t.Status == TaskStatusReported || t.Status == TaskStatusReviewed) && !isFastRejectReady(t) && slices.Contains(t.RequiredWitnesses, s.MemberName) && !slices.ContainsFunc(t.Reviews, func(r ReviewRecord) bool { return r.Witness == s.MemberName })
	}
	return t.Status == TaskStatusActive && t.Lease != nil && t.Assignee == s.MemberName
}

// AuthorizeFariTask resolves identity from the swarm's current enrollment.
// A dispatch receipt alone is insufficient if the member or lease has changed.
func (m *Manager) AuthorizeFariTask(s RemoteFariSession) (RemoteFariSession, error) {
	ls, err := m.getLive(s.SwarmID)
	if err != nil {
		return RemoteFariSession{}, err
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	mem := ls.aggregate.Member(s.MemberName)
	if m.closing.Load() || !ls.active.Load() || !s.TaskWorker || s.SessionID == "" || s.ConvID == "" ||
		mem == nil || mem.State == MemberStateKilled || mem.PublicID == "" || mem.PublicID != s.PublicID || mem.Transport != TransportComlink ||
		mem.ComlinkPeer == "" || mem.ComlinkPeer != s.EnrolledPeer || s.Peer == "" || !isComlinkConvID(mem.ConversationID) || !ls.validFariTaskLocked(s) {
		return RemoteFariSession{}, ErrRemoteControlUnavailable
	}
	s.HostConvID, s.Role = mem.ConversationID, mem.Role
	return s, nil
}
