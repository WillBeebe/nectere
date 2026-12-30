package comlinkbridge

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// RemoteOperations is the sole mutable owner of daemon-wide dispatch, child
// ownership and grant nonce admission records. Transport authentication is
// supplied by PeerSessions; task authorization remains with the swarm port.
// Lock order is sessions -> operations. No operation holds mu across delivery,
// swarm calls or persistence I/O.
type RemoteOperations struct {
	delivery                remoteDelivery
	maxTransferBytes        int64
	autoCheckpointWorkspace bool
	mu                      sync.Mutex
	swarms                  SwarmFederationAPI
	persistence             *federationPersistence
	activeDispatches        map[string]*RemoteDispatchRecord
	remoteChildren          map[string]*RemoteChildRecord
	seenGrantNonces         map[string]SeenGrantNonce
	childRunning            map[string]bool
}

func newRemoteOperations(swarms SwarmFederationAPI, persistence *federationPersistence) *RemoteOperations {
	return &RemoteOperations{swarms: swarms, persistence: persistence, activeDispatches: make(map[string]*RemoteDispatchRecord), remoteChildren: make(map[string]*RemoteChildRecord), seenGrantNonces: make(map[string]SeenGrantNonce)}
}

// CheckAndRecordGrantNonce checks if nonceKey was previously accepted (anti-replay)
// and atomically records and persists it in daemon-wide federation storage.
func (f *RemoteOperations) CheckAndRecordGrantNonce(nonceKey string, expiresAt, now time.Time) bool {
	if f == nil || nonceKey == "" || f.persistence.initializationError() != nil {
		return true
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if f.persistence.journalEnabled() {
		return f.recordDurableNonce(nonceKey, expiresAt, now) != nil
	}
	f.mu.Lock()
	useDirect := f.persistence.hasSQL()
	var prunedKeys []string
	for k, rec := range f.seenGrantNonces {
		if !rec.ExpiresAt.IsZero() && now.After(rec.ExpiresAt.Add(1*time.Hour)) {
			delete(f.seenGrantNonces, k)
			if useDirect {
				prunedKeys = append(prunedKeys, k)
			}
		}
	}
	if _, exists := f.seenGrantNonces[nonceKey]; exists {
		f.mu.Unlock()
		return true
	}
	var evictedKey string
	if len(f.seenGrantNonces) >= DefaultMsgIDCacheMax {
		f.mu.Unlock()
		return true
	}
	gn := SeenGrantNonce{
		Key:       nonceKey,
		ExpiresAt: expiresAt,
		SeenAt:    now,
	}
	f.seenGrantNonces[nonceKey] = gn
	if useDirect {
		seq := f.persistence.nextRevision()
		f.mu.Unlock()
		f.persistence.persistNonceRecord(gn, evictedKey, prunedKeys, now.Add(-1*time.Hour), seq)
		return false
	}
	f.mu.Unlock()
	f.persistence.persistFreshSnapshot()
	return false
}

// UpsertRemoteChild records or updates a remote child swarm record in daemon-wide
// persistence (<dataDir>/comlink_federation.db or comlink_federation.json, NOT per-swarm nexum.db).
func (f *RemoteOperations) UpsertRemoteChild(rec RemoteChildRecord) {
	if f == nil || rec.ChildSwarmID == "" {
		return
	}
	now := time.Now().UTC()
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = now
	}
	rec.UpdatedAt = now
	f.mu.Lock()
	if prev := f.remoteChildren[rec.ChildSwarmID]; prev != nil {
		if rec.CreatedAt.IsZero() || prev.CreatedAt.Before(rec.CreatedAt) {
			rec.CreatedAt = prev.CreatedAt
		}
		if rec.CodeSyncMode == "" {
			rec.CodeSyncMode = prev.CodeSyncMode
		}
		if rec.CodeSyncRepoDir == "" {
			rec.CodeSyncRepoDir = prev.CodeSyncRepoDir
		}
		if rec.CodeSyncBaseSHA == "" {
			rec.CodeSyncBaseSHA = prev.CodeSyncBaseSHA
		}
		if rec.ProtectedScope == nil && prev.ProtectedScope != nil {
			rec.ProtectedScope = cloneProtectedScopePtr(prev.ProtectedScope)
		}
		if rec.PolicySHA == "" && prev.PolicySHA != "" {
			rec.PolicySHA = prev.PolicySHA
		}
	}
	cp := cloneRemoteChildRecord(rec)
	f.remoteChildren[rec.ChildSwarmID] = &cp
	if f.persistence.hasSQL() {
		seq := f.persistence.nextRevision()
		f.mu.Unlock()
		f.persistence.persistChildUpsert(cp, seq)
		return
	}
	f.mu.Unlock()
	f.persistence.persistFreshSnapshot()
}

func (f *RemoteOperations) deleteRemoteChild(childSwarmID string) {
	if f == nil || childSwarmID == "" {
		return
	}
	f.mu.Lock()
	if _, exists := f.remoteChildren[childSwarmID]; !exists {
		f.mu.Unlock()
		return
	}
	delete(f.remoteChildren, childSwarmID)
	if f.persistence.hasSQL() {
		seq := f.persistence.nextRevision()
		f.mu.Unlock()
		f.persistence.persistChildDelete(childSwarmID, seq)
		return
	}
	f.mu.Unlock()
	f.persistence.persistFreshSnapshot()
}

func (f *RemoteOperations) recordOutboundChildForDispatch(peerNum, swarmID, parentTaskName, childSwarmID string, grantRaw json.RawMessage, codeSync *CodeSyncSpec) (created bool, err error) {
	if f == nil || strings.TrimSpace(childSwarmID) == "" || strings.TrimSpace(peerNum) == "" {
		return false, nil
	}
	rec := RemoteChildRecord{
		ChildSwarmID:    strings.TrimSpace(childSwarmID),
		ParentSwarmID:   strings.TrimSpace(swarmID),
		ParentTaskName:  strings.TrimSpace(parentTaskName),
		ChildPeerNumber: strings.TrimSpace(peerNum),
		Direction:       "outbound",
		Status:          "active",
	}
	if len(grantRaw) > 0 {
		if payload, grant, pErr := parseChildDispatchPayload(grantRaw); pErr == nil && grant.ChildSwarmID != "" {
			rec.ParentTaskID = grant.ParentTaskID
			rec.DelegatePubID = grant.DelegatePubID
			rec.DelegationGrantHash = swarm.DelegationGrantHash(grant)
			rec.RemoteMemberQuota = grant.RemoteMemberQuota
			rec.ProtectedScope = cloneProtectedScopePtr(payload.ProtectedScope)
			rec.PolicySHA = payload.PolicySHA
			if rec.ParentSwarmID == "" {
				rec.ParentSwarmID = grant.ParentSwarmID
			}
		}
	}
	if codeSync != nil {
		rec.CodeSyncMode = codeSync.Mode
		rec.CodeSyncBaseSHA = codeSync.BaseSHA
		if rec.CodeSyncBaseSHA == "" {
			rec.CodeSyncBaseSHA = codeSync.CommitSHA
		}
	}
	now := time.Now().UTC()
	rec.CreatedAt = now
	rec.UpdatedAt = now
	f.mu.Lock()
	if prev := f.remoteChildren[rec.ChildSwarmID]; prev != nil {
		if prev.Direction != "outbound" || (prev.ChildPeerNumber != "" && prev.ChildPeerNumber != rec.ChildPeerNumber) {
			f.mu.Unlock()
			return false, fmt.Errorf("comlinkbridge: child swarm %q already registered with conflicting ownership (direction=%s peer=%.16s)", rec.ChildSwarmID, prev.Direction, prev.ChildPeerNumber)
		}
		if !prev.CreatedAt.IsZero() {
			rec.CreatedAt = prev.CreatedAt
		}
		if rec.ParentTaskID == "" {
			rec.ParentTaskID = prev.ParentTaskID
		}
		if rec.DelegatePubID == "" {
			rec.DelegatePubID = prev.DelegatePubID
		}
		if rec.DelegationGrantHash == "" {
			rec.DelegationGrantHash = prev.DelegationGrantHash
		}
		if rec.RemoteMemberQuota == 0 {
			rec.RemoteMemberQuota = prev.RemoteMemberQuota
		}
		if rec.CodeSyncMode == "" {
			rec.CodeSyncMode = prev.CodeSyncMode
		}
		if rec.CodeSyncRepoDir == "" {
			rec.CodeSyncRepoDir = prev.CodeSyncRepoDir
		}
		if rec.CodeSyncBaseSHA == "" {
			rec.CodeSyncBaseSHA = prev.CodeSyncBaseSHA
		}
		if rec.ProtectedScope == nil && prev.ProtectedScope != nil {
			rec.ProtectedScope = cloneProtectedScopePtr(prev.ProtectedScope)
		}
		if rec.PolicySHA == "" && prev.PolicySHA != "" {
			rec.PolicySHA = prev.PolicySHA
		}
	} else {
		created = true
	}
	cp := cloneRemoteChildRecord(rec)
	f.remoteChildren[rec.ChildSwarmID] = &cp
	if f.persistence.hasSQL() {
		seq := f.persistence.nextRevision()
		f.mu.Unlock()
		f.persistence.persistChildUpsert(cp, seq)
		return created, nil
	}
	f.mu.Unlock()
	f.persistence.persistFreshSnapshot()
	return created, nil
}

// GetRemoteChild returns the persisted RemoteChildRecord for childSwarmID, if any.
func (f *RemoteOperations) GetRemoteChild(childSwarmID string) (RemoteChildRecord, bool) {
	if f == nil || childSwarmID == "" {
		return RemoteChildRecord{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec := f.remoteChildren[childSwarmID]
	if rec == nil {
		return RemoteChildRecord{}, false
	}
	return cloneRemoteChildRecord(*rec), true
}

// ListRemoteChildren returns a snapshot slice of all persisted RemoteChildRecords.
func (f *RemoteOperations) ListRemoteChildren() []RemoteChildRecord {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]RemoteChildRecord, 0, len(f.remoteChildren))
	for _, rec := range f.remoteChildren {
		if rec != nil {
			out = append(out, cloneRemoteChildRecord(*rec))
		}
	}
	return out
}

func (f *RemoteOperations) swarmMetadata(swarmID string) (workspaceURIs []string, permissionPolicy string) {
	if f == nil || f.swarms == nil || swarmID == "" {
		return nil, ""
	}
	if rv := reflect.ValueOf(f.swarms); rv.Kind() == reflect.Ptr && rv.IsNil() {
		return nil, ""
	}
	getter, ok := f.swarms.(swarmSnapshotGetter)
	if !ok {
		return nil, ""
	}
	snap, found := getter.GetSwarm(swarmID)
	if !found || snap == nil {
		return nil, ""
	}
	if len(snap.WorkspaceURIs) > 0 {
		workspaceURIs = append([]string(nil), snap.WorkspaceURIs...)
	}
	return workspaceURIs, snap.PermissionPolicy
}

func (f *RemoteOperations) swarmSiblingScopes(swarmID, excludeTaskName string) []swarm.SiblingTaskScope {
	if f == nil || f.swarms == nil || swarmID == "" {
		return nil
	}
	if rv := reflect.ValueOf(f.swarms); rv.Kind() == reflect.Ptr && rv.IsNil() {
		return nil
	}
	getter, ok := f.swarms.(swarmSnapshotGetter)
	if !ok {
		return nil
	}
	snap, found := getter.GetSwarm(swarmID)
	if !found || snap == nil {
		return nil
	}
	scopes := swarm.CollectSiblingTaskScopesFromSnapshot(snap, excludeTaskName)
	const maxWireSiblingScopes = 16
	if len(scopes) > maxWireSiblingScopes {
		scopes = scopes[:maxWireSiblingScopes]
	}
	return scopes
}

// authorizeWorkReportCodeSync fails closed unless f.swarms authoritatively confirms
// that memberName is an active TransportComlink member holding the live TaskLease
// for taskName in an active swarm, that the task is writable (!ReadOnly), that wireGen
// matches the authoritative live TaskRecord.Generation (never trusting wire over live),
// and that csSpec satisfies reverse code-sync mode/SHA/disjoint-ref constraints.
func (f *RemoteOperations) authorizeWorkReportCodeSync(swarmID, memberName, taskName string, wireGen uint64, csSpec *CodeSyncSpec) (string, uint64, error) {
	if f == nil || f.swarms == nil {
		return "", 0, errors.New("swarm manager unavailable for authoritative code_sync authorization")
	}
	if rv := reflect.ValueOf(f.swarms); rv.Kind() == reflect.Ptr && rv.IsNil() {
		return "", 0, errors.New("swarm manager unavailable for authoritative code_sync authorization")
	}
	if csSpec == nil {
		return "", 0, fmt.Errorf("%w: nil code_sync spec", ErrInvalidGitSpec)
	}
	var (
		canonicalTask string
		liveGen       uint64
		err           error
	)
	if auth, ok := f.swarms.(remoteWorkReportAuthorizer); ok {
		canonicalTask, liveGen, err = auth.AuthorizeRemoteWorkReportCodeSync(swarmID, memberName, taskName, wireGen)
		if err != nil {
			return "", 0, err
		}
	} else if getter, ok := f.swarms.(swarmSnapshotGetter); ok {
		snap, found := getter.GetSwarm(swarmID)
		if !found || snap == nil {
			return "", 0, fmt.Errorf("swarm %q not found", swarmID)
		}
		if snap.Status != swarm.SwarmStatusActive {
			return "", 0, fmt.Errorf("swarm %q is not active (status=%s)", swarmID, snap.Status)
		}
		normMem := normalizeMember(memberName)
		mem := snap.Members[normMem]
		if mem == nil || mem.State == swarm.MemberStateKilled {
			return "", 0, fmt.Errorf("remote member @%s not found or killed", memberName)
		}
		if mem.Transport != swarm.TransportComlink {
			return "", 0, fmt.Errorf("member @%s is not a remote comlink member (transport=%q)", normMem, mem.Transport)
		}
		rec := snap.Tasks[strings.TrimSpace(taskName)]
		if rec == nil {
			return "", 0, fmt.Errorf("task %q not found", taskName)
		}
		if rec.Status != swarm.TaskStatusActive || rec.Lease == nil {
			return "", 0, fmt.Errorf("task %q is not active (status=%s)", rec.Name, rec.Status)
		}
		if normalizeMember(rec.Assignee) != normMem {
			return "", 0, fmt.Errorf("only leased worker @%s may apply code_sync on task %q (caller=@%s)", rec.Assignee, rec.Name, normMem)
		}
		if rec.ReadOnly {
			return "", 0, fmt.Errorf("task %q is read-only and cannot accept reverse code_sync", rec.Name)
		}
		if rec.Generation == 0 {
			return "", 0, fmt.Errorf("task %q has invalid generation 0", rec.Name)
		}
		if wireGen > 0 && wireGen != rec.Generation {
			return "", 0, fmt.Errorf("task %q generation mismatch: wire=%d live=%d", rec.Name, wireGen, rec.Generation)
		}
		if wireGen == 0 && rec.Generation > 1 {
			return "", 0, fmt.Errorf("task %q reverse code_sync requires explicit generation=%d on reworked task", rec.Name, rec.Generation)
		}
		canonicalTask = rec.Name
		liveGen = rec.Generation
	} else {
		return "", 0, errors.New("swarm API lacks authoritative lease/generation verification for reverse code_sync")
	}
	if canonicalTask == "" || liveGen == 0 || liveGen > 999999 {
		return "", 0, fmt.Errorf("%w: invalid authoritative task/generation (%q, %d)", ErrInvalidGitSpec, canonicalTask, liveGen)
	}
	switch csSpec.Mode {
	case CodeSyncModeGitBundle:
	case CodeSyncModeGitRef:
		expectedRef, rErr := BuildDisjointRefName(swarmID, canonicalTask, int(liveGen), CodeSyncDirectionOut)
		if rErr != nil {
			return "", 0, rErr
		}
		if csSpec.RefName != expectedRef {
			return "", 0, fmt.Errorf("%w: reverse git_ref %q does not match expected %q", ErrInvalidGitSpec, csSpec.RefName, expectedRef)
		}
	default:
		return "", 0, fmt.Errorf("%w: unsupported reverse code_sync mode %q", ErrInvalidGitSpec, csSpec.Mode)
	}
	if csSpec.CommitSHA != "" {
		if err := ValidateGitSHA(csSpec.CommitSHA); err != nil {
			return "", 0, err
		}
	}
	if csSpec.BaseSHA != "" {
		if err := ValidateGitSHA(csSpec.BaseSHA); err != nil {
			return "", 0, err
		}
	}
	return canonicalTask, liveGen, nil
}
