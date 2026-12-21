package comlinkbridge

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nectere/v2/internal/coordination"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

// The capability is in the signed challenge as well as the discovery list.
// Neither a profile update nor an unsigned heartbeat can change the codec.
const ComlinkCapFari = coordination.Protocol
const challengePrefix = ComlinkCapFari + ":"

func coordinationChallenge() string { return challengePrefix + generateRandomHex(32) }

func offersCoordination(nonce string) bool {
	return strings.HasPrefix(nonce, challengePrefix) && len(nonce) == len(challengePrefix)+64
}

var errFariInactive = errors.New("comlinkbridge: verified Fari circuit required")

// A link belongs to exactly one verified handshake. Secondary lanes share
// its lifetime, replay window and sequence allocator, never its call binding.
type coordinationLink struct {
	primary, outbound, inbound string
	public                     nex.Public
	next                       atomic.Uint64
	receive                    coordinationReceiver
	// Task assignments and remote bindings are protected by PeerSessions.mu.
	tasks   map[streamKey]swarm.RemoteFariSession
	grants  map[string]taskDispatchGrant
	workers map[string]*taskConversation
}

func newCoordinationLink(call, local, remote string, peer nex.Public) *coordinationLink {
	return &coordinationLink{
		primary: call, public: peer,
		outbound: nex.Hash([]string{ComlinkCapFari, call, local, remote}),
		inbound:  nex.Hash([]string{ComlinkCapFari, call, remote, local}),
	}
}

func activeFariLink(c *hostCircuit) *coordinationLink {
	if c == nil || c.fariLink == nil || c.fariLink.primary != c.callID || !c.helloVerified || c.state != CircuitOnline || c.peerPubID != c.fariLink.public.ID() {
		return nil
	}
	return c.fariLink
}

func (f *PeerSessions) fariActive(peerNum, callID string) bool {
	f.mu.lockInternal()
	defer f.mu.unlockInternal()
	c := f.circuits[peerNum]
	return activeFariLink(c) != nil && c.callID == callID && f.callToPeer[callID] == peerNum
}

func (f *PeerSessions) taskFariSession(swarmID, memberName string) (swarm.RemoteFariSession, bool) {
	f.mu.lockInternal()
	defer f.mu.unlockInternal()
	k := streamKey{SwarmID: swarmID, MemberName: normalizeMember(memberName)}
	peer := f.memberToPeer[memberKey(swarmID, memberName)]
	link := activeFariLink(f.circuits[peer])
	if _, ok := f.authorizedStreams[peer][k]; !ok || link == nil {
		return swarm.RemoteFariSession{}, false
	}
	s, ok := link.tasks[k]
	return s, ok && s.Peer == peer
}

func (f *PeerSessions) wakeTaskFari(ctx context.Context, s swarm.RemoteFariSession) error {
	if current, ok := f.taskFariSession(s.SwarmID, s.MemberName); !ok || current != s {
		return errFariInactive
	}
	return f.sendV2RawOp(ctx, s.Peer, remoteOpMessage{NectereOp: OpFariWake, SwarmID: s.SwarmID, MemberName: s.MemberName, OperationID: s.SessionID, ConvID: s.ConvID}, true)
}

const (
	OpFariWake     = "fari_wake"
	OpFariRequest  = "fari_request"
	OpFariResponse = "fari_response"
)

type coordinationReceiver struct {
	partial map[uint64]*assembly
	bytes   int
	mu      sync.Mutex
	high    uint64
	seen    [4096]uint64
}
