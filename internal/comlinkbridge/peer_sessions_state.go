package comlinkbridge

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"
)

// SetStateDir reconfigures the persistence owner before restoring detached state.
func (f *PeerSessions) SetStateDir(dir string) error {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return nil
	}
	f.mu.Lock()
	closed := f.closed
	f.mu.Unlock()
	if closed {
		return nil
	}
	if err := f.persistence.setStateDir(dir); err != nil {
		return err
	}
	err := f.LoadState()
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// Caller holds the session lock. RemoteOperations captures its records and
// allocates the revision while its own lock is held, forming one snapshot.
func (f *PeerSessions) buildPersistSnapshotLocked() (persistedFederationState, uint64) {
	if !f.persistence.enabled() {
		return persistedFederationState{}, 0
	}
	snap := persistedFederationState{Version: 1, DaemonPubID: f.daemonPub.ID(), UpdatedAt: time.Now().UTC()}
	for _, c := range f.circuits {
		if c.state != CircuitClosed {
			snap.Circuits = append(snap.Circuits, persistedCircuitLocked(c))
		}
	}
	return f.remoteOperations().completeSnapshot(snap)
}

func (f *PeerSessions) federationSnapshot() (persistedFederationState, uint64) {
	f.mu.lockInternal()
	defer f.mu.unlockInternal()
	return f.buildPersistSnapshotLocked()
}

func (f *PeerSessions) persistSnapshot(snap persistedFederationState, seq uint64) {
	f.persistence.persistSnapshot(snap, seq)
}

func (f *PeerSessions) persistCircuitPointOrSnapshot(pc persistedCircuit, deleted bool, snap persistedFederationState, seq uint64) {
	f.persistence.persistCircuitPointOrSnapshot(pc, deleted, snap, seq)
}

func (f *PeerSessions) persistDispatchPointOrSnapshot(rec RemoteDispatchRecord, deleted bool, snap persistedFederationState, seq uint64) {
	f.persistence.persistDispatchPointOrSnapshot(rec, deleted, snap, seq)
}

func (f *PeerSessions) persistChildUpsert(rec RemoteChildRecord, seq uint64) {
	f.persistence.persistChildUpsert(rec, seq)
}

func (f *PeerSessions) persistChildDelete(childSwarmID string, seq uint64) {
	f.persistence.persistChildDelete(childSwarmID, seq)
}

func (f *PeerSessions) persistNonceRecord(gn SeenGrantNonce, evictedKey string, prunedKeys []string, pruneBefore time.Time, seq uint64) {
	f.persistence.persistNonceRecord(gn, evictedKey, prunedKeys, pruneBefore, seq)
}

// LoadState restores persisted daemon-wide hostCircuits, authorizedStreams, queued outbound
// frames, and active remote dispatch records from <dataDir>/comlink_federation.json.
func (f *PeerSessions) LoadState() error {
	snap, err := f.persistence.loadSnapshot()
	if err != nil {
		return err
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	for _, pc := range snap.Circuits {
		if !numberBase36Regex.MatchString(pc.PeerNumber) {
			continue
		}
		restorePeerGitRefCooldown(pc.PeerNumber, pc.GitRefFailures, pc.GitRefCooldownUntil)
		if _, exists := f.circuits[pc.PeerNumber]; exists {
			continue
		}
		c := &hostCircuit{
			peerNumber:     pc.PeerNumber,
			peerSpec:       pc.PeerSpec,
			state:          CircuitReconnecting,
			inbound:        pc.Inbound,
			protoVersion:   pc.ProtoVersion,
			streams:        make(map[streamKey]*virtualStream, len(pc.Streams)),
			queuedOutbound: append([]queuedOutbound(nil), pc.QueuedOutbound...),
			lastActivity:   pc.UpdatedAt,
			disconnectedAt: pc.UpdatedAt,
			lastDropReason: redialReasonRestored,
		}
		for i := range pc.Streams {
			st := pc.Streams[i]
			norm := normalizeMember(st.MemberName)
			st.MemberName = norm
			sk := streamKey{SwarmID: st.SwarmID, MemberName: norm}
			c.streams[sk] = &st
			if f.authorizedStreams[pc.PeerNumber] == nil {
				f.authorizedStreams[pc.PeerNumber] = make(map[streamKey]struct{})
			}
			f.authorizedStreams[pc.PeerNumber][sk] = struct{}{}
			f.memberToPeer[memberKey(st.SwarmID, norm)] = pc.PeerNumber
		}
		f.circuits[pc.PeerNumber] = c
	}
	if f.persistence.journalEnabled() {
		for _, r := range snap.Operations {
			if r.Direction != "outbound" || r.Phase != "intended" || missingDurableTransfer(r) {
				continue
			}
			c := f.circuits[r.PeerNumber]
			if c == nil {
				continue
			}
			var op remoteOpMessage
			if err := json.Unmarshal(r.Frame, &op); err != nil {
				return err
			}
			found := false
			for _, q := range c.queuedOutbound {
				if q.MsgID == op.MsgID {
					found = true
					break
				}
			}
			if !found {
				c.queuedOutbound = append(c.queuedOutbound, queuedOutbound{MsgID: op.MsgID, Op: op.NectereOp, SwarmID: op.SwarmID, MemberName: op.MemberName, TaskName: op.TaskName, FrameJSON: string(r.Frame), EnqueuedAt: r.CreatedAt})
			}
		}
	}
	f.operations.restore(snap)
	return nil
}
