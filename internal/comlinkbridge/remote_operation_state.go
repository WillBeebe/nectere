package comlinkbridge

import (
	"github.com/WillBeebe/nectere/internal/swarm"
	"log"
	"time"
)

// completeSnapshot runs under the session lock. Allocate the revision before
// releasing the operation lock, so an older snapshot cannot claim a revision
// newer than a child/nonce mutation that it did not include.
func (o *RemoteOperations) completeSnapshot(snap persistedFederationState) (persistedFederationState, uint64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, rec := range o.activeDispatches {
		snap.ActiveDispatches = append(snap.ActiveDispatches, *rec)
	}
	for _, rec := range o.remoteChildren {
		if rec != nil {
			snap.RemoteChildren = append(snap.RemoteChildren, *rec)
		}
	}
	for _, rec := range o.seenGrantNonces {
		snap.SeenGrantNonces = append(snap.SeenGrantNonces, rec)
	}
	return snap, o.persistence.nextRevision()
}
func (o *RemoteOperations) restore(snap persistedFederationState) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, rec := range snap.ActiveDispatches {
		key := dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)
		if _, ok := o.activeDispatches[key]; !ok {
			cp := rec
			o.activeDispatches[key] = &cp
		}
	}
	for _, rec := range snap.RemoteChildren {
		if rec.ChildSwarmID != "" {
			if _, ok := o.remoteChildren[rec.ChildSwarmID]; !ok {
				cp := rec
				o.remoteChildren[rec.ChildSwarmID] = &cp
			}
		}
	}
	for _, rec := range snap.SeenGrantNonces {
		if rec.Key != "" {
			if _, ok := o.seenGrantNonces[rec.Key]; !ok {
				o.seenGrantNonces[rec.Key] = rec
			}
		}
	}
}
func (o *RemoteOperations) recordDispatch(rec RemoteDispatchRecord) {
	o.mu.Lock()
	defer o.mu.Unlock()
	cp := rec
	o.activeDispatches[dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)] = &cp
}
func (o *RemoteOperations) dispatches() []RemoteDispatchRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]RemoteDispatchRecord, 0, len(o.activeDispatches))
	for _, r := range o.activeDispatches {
		if r != nil {
			out = append(out, *r)
		}
	}
	return out
}
func (o *RemoteOperations) dispatchPeer(swarmID, member, task string, generation uint64) string {
	o.mu.Lock()
	defer o.mu.Unlock()
	if swarmID != "" && member != "" && task != "" {
		if r := o.activeDispatches[dispatchKey(swarmID, task, member)]; r != nil && r.PeerNumber != "" {
			return r.PeerNumber
		}
	}
	if swarmID != "" && (task != "" || member != "") {
		for _, r := range o.activeDispatches {
			if r == nil || r.SwarmID != swarmID || r.PeerNumber == "" {
				continue
			}
			if task != "" && r.TaskName != task {
				continue
			}
			if member != "" && r.MemberName != member {
				continue
			}
			if generation > 0 && r.Generation > 0 && r.Generation != generation {
				continue
			}
			return r.PeerNumber
		}
	}
	return ""
}
func (o *RemoteOperations) removeMemberDispatches(swarmID, member string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for key, r := range o.activeDispatches {
		if r.SwarmID == swarmID && r.MemberName == member {
			delete(o.activeDispatches, key)
		}
	}
}
func (o *RemoteOperations) removeStreamDispatches(peer string, streams map[streamKey]struct{}) []RemoteDispatchRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []RemoteDispatchRecord
	for key, r := range o.activeDispatches {
		if r.PeerNumber == peer {
			if _, ok := streams[streamKey{r.SwarmID, normalizeMember(r.MemberName)}]; ok {
				out = append(out, *r)
				delete(o.activeDispatches, key)
			}
		}
	}
	return out
}
func (o *RemoteOperations) completeDispatches(swarmID, member string, generation uint64, tasks ...string) []RemoteDispatchRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []RemoteDispatchRecord
	for _, task := range tasks {
		if task == "" {
			continue
		}
		key := dispatchKey(swarmID, task, member)
		if r := o.activeDispatches[key]; r != nil && (r.Generation == 0 || generation == 0 || r.Generation == generation) {
			out = append(out, *r)
			delete(o.activeDispatches, key)
		}
	}
	return out
}

type remoteCircuitLiveness struct {
	state                        CircuitState
	disconnectedAt, lastActivity time.Time
}

func (o *RemoteOperations) expireDispatches(now time.Time, timeout time.Duration, circuits map[string]remoteCircuitLiveness, held ...map[string]bool) []RemoteDispatchRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []RemoteDispatchRecord
	for key, r := range o.activeDispatches {
		if len(held) > 0 && held[0][key] {
			continue
		}
		c, ok := circuits[r.PeerNumber]
		if ok && c.state == CircuitOnline {
			continue
		}
		since := r.DispatchedAt
		if ok {
			if !c.disconnectedAt.IsZero() && c.disconnectedAt.After(since) {
				since = c.disconnectedAt
			} else if c.disconnectedAt.IsZero() && !c.lastActivity.IsZero() && c.lastActivity.After(since) {
				since = c.lastActivity
			}
		}
		if now.Sub(since) <= timeout {
			continue
		}
		out = append(out, *r)
		delete(o.activeDispatches, key)
	}
	return out
}

// submitWorkReport receives already authenticated stream identity. The swarm
// port still performs current membership/lease/generation authorization.
func (o *RemoteOperations) submitWorkReport(swarmID, member, task, content string, op remoteOpMessage, expectedGen uint64) bool {
	if o.swarms == nil {
		return true
	}
	var err error
	var receipt *swarm.TaskRecord
	if submitter, ok := o.swarms.(remoteWorkReportGenSubmitter); ok && expectedGen > 0 {
		receipt, err = submitter.SubmitRemoteWorkReportForGeneration(swarmID, member, task, content, op.Summary, op.Slot, op.Outcome, op.Attestation, expectedGen)
	} else {
		receipt, err = o.swarms.SubmitRemoteWorkReport(swarmID, member, task, content, op.Summary, op.Slot, op.Outcome, op.Attestation)
	}
	if err != nil {
		log.Printf("[comlinkbridge/federation] SubmitRemoteWorkReport(%s/%s): %v", member, task, err)
		return false
	}
	if receipt != nil {
		if err := o.acknowledgeRemoteTask(swarmID, member, task, receipt.Generation, receipt); err != nil {
			return false
		}
	}
	return true
}
func (o *RemoteOperations) submitWitnessReview(swarmID, member string, op remoteOpMessage) {
	if o.swarms != nil {
		if receipt, err := o.swarms.SubmitRemoteWitnessReview(swarmID, member, op.TaskName, op.Dissent, op.Assessment, op.Attestation); err != nil {
			log.Printf("[comlinkbridge/federation] SubmitRemoteWitnessReview(%s/%s): %v", member, op.TaskName, err)
		} else if receipt != nil {
			if err := o.acknowledgeRemoteTask(swarmID, member, op.TaskName, receipt.Generation, receipt); err != nil {
				log.Printf("[comlinkbridge/federation] witness receipt journal: %v", err)
			}
		}
	}
}
