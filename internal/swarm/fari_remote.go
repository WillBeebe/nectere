package swarm

import (
	"context"
	"errors"
	"time"
)

// RemoteFariSession is the public binding of a currently authenticated remote
// enrollment. SessionID identifies a single grant, never its bearer token.
// ConvID identifies the caller on the other host. HostConvID identifies the
// corresponding member on the swarm host. The two need not be identical.
type RemoteFariSession struct {
	SwarmID, Peer, MemberName, Role         string
	ConvID, HostConvID, PublicID, SessionID string
	EnrolledPeer                            string // dispatches may use a local contact alias, Peer is the authenticated number
	TaskWorker                              bool
	TaskName, TaskID                        string
	Generation                              uint64
	Review                                  bool
}

// FariSession may be called under the swarm lock. It must only inspect the
// bridge's own state. WakeFari is always called after releasing the lock.
type fariSessionBridge interface {
	FariSession(swarmID, memberName string) (RemoteFariSession, bool)
	WakeFari(context.Context, RemoteFariSession) error
}

func (m *Manager) fariSessionBridge() fariSessionBridge {
	b, _ := m.RemoteControlBridge().(fariSessionBridge)
	return b
}

// A synthetic dispatch record or a matching conversation name alone cannot
// authorize signing. Require the exact grant and the original enrolled key.
func (ls *liveSwarm) fariParticipantLocked(b fariSessionBridge, mem *MemberRecord) (RemoteFariSession, bool) {
	if mem == nil || mem.State == MemberStateKilled || mem.PublicID == "" {
		return RemoteFariSession{}, false
	}
	if mem.Transport != TransportComlink && mem.ComlinkPeer == "" && !isComlinkConvID(mem.ConversationID) {
		return RemoteFariSession{}, true
	}
	if b == nil || mem.ComlinkPeer == "" {
		return RemoteFariSession{}, false
	}
	s, ok := b.FariSession(ls.swarmID, mem.Name)
	enrolledPeer := s.Peer
	if s.TaskWorker {
		enrolledPeer = s.EnrolledPeer
	}
	if !ok || s.SwarmID != ls.swarmID || enrolledPeer != mem.ComlinkPeer || s.MemberName != mem.Name || s.Role != mem.Role ||
		s.SessionID == "" || s.ConvID == "" || s.HostConvID == "" || s.HostConvID != mem.ConversationID || s.PublicID != mem.PublicID ||
		s.TaskWorker != isComlinkConvID(mem.ConversationID) || (s.TaskWorker && !ls.validFariTaskLocked(s)) {
		return RemoteFariSession{}, false
	}
	return s, true
}

// RemoteFari is the only attached-member entry point. The authenticated
// bridge supplies the session separately from all caller-controlled fields.
func (m *Manager) RemoteFari(ctx context.Context, session RemoteFariSession, req FariRequest) (*FariResponse, error) {
	if session.SessionID == "" || session.SwarmID == "" || session.HostConvID == "" {
		return nil, errors.New("fari: authenticated remote attachment required")
	}
	return m.fari(ctx, session.SwarmID, session.HostConvID, req, session)
}

func (m *Manager) wakeFariPeer(session RemoteFariSession) {
	m.launchAsync(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if bridge := m.fariSessionBridge(); bridge != nil {
			_ = bridge.WakeFari(ctx, session)
		}
	})
}
