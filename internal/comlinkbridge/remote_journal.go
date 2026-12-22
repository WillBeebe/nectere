package comlinkbridge

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
)

var ErrRemoteOutcomeUnknown = errors.New("comlinkbridge: remote outcome unknown")
var ErrRemoteOperationConflict = errors.New("comlinkbridge: conflicting remote operation")
var ErrGrantNonceCapacity = errors.New("comlinkbridge: nonce replay window at capacity")

type remoteUnknownError struct {
	operationID string
	cause       error
}

func (e *remoteUnknownError) Error() string {
	return fmt.Sprintf("%v: operation %s: %v", ErrRemoteOutcomeUnknown, e.operationID, e.cause)
}
func (e *remoteUnknownError) Unwrap() []error            { return []error{ErrRemoteOutcomeUnknown, e.cause} }
func (e *remoteUnknownError) RemoteOutcomeUnknown() bool { return true }
func unknownRemote(id string, cause error) error         { return &remoteUnknownError{id, cause} }

func cloneRemoteOperation(r RemoteOperationRecord) RemoteOperationRecord {
	r.OperationRecord = state.CloneOperationRecord(r.OperationRecord)
	r.Frame = append(json.RawMessage(nil), r.Frame...)
	return r
}
func remoteOperationID(direction, peer, kind, scope string) string {
	raw, _ := json.Marshal([]string{direction, peer, kind, scope})
	return state.OperationDigest(raw)
}

// journalSnapshotLocked overlays durable authority on a detached session snapshot.
// p.mu is outermost. Session/operation code must never enter this owner while
// holding its state lock. Legacy background snapshots cannot erase journal rows.
func (p *federationPersistence) journalSnapshotLocked(s persistedFederationState) persistedFederationState {
	if !p.journalEnabled() {
		return s
	}
	if len(p.operations) > 0 || p.journalMetadata != nil {
		if p.journalMetadata == nil {
			metadata, err := p.journalPermit.Load().CompatibilityMetadata()
			if err == nil {
				p.journalMetadata = &metadata
			}
		}
		if p.journalMetadata != nil {
			copy := *p.journalMetadata
			s.Compatibility = &copy
		}
	}
	s.Operations = nil
	for _, r := range p.operations {
		s.Operations = append(s.Operations, cloneRemoteOperation(r))
	}
	sort.Slice(s.Operations, func(i, j int) bool { return s.Operations[i].OperationID < s.Operations[j].OperationID })
	nonces := make(map[string]SeenGrantNonce, len(s.SeenGrantNonces)+len(p.journalNonces))
	for k, n := range p.journalNonces {
		nonces[k] = n
	}
	s.SeenGrantNonces = nil
	for _, n := range nonces {
		s.SeenGrantNonces = append(s.SeenGrantNonces, n)
	}
	return s
}
func (p *federationPersistence) restoreJournalLocked(s persistedFederationState) error {
	if err := validateFederationDurability(FederationDurabilityState{s.Compatibility, s.Operations}, true); err != nil {
		return err
	}
	if s.Compatibility != nil {
		copy := *s.Compatibility
		p.journalMetadata = &copy
	}
	for _, r := range s.Operations {
		if _, exists := p.operations[r.OperationID]; exists {
			return fmt.Errorf("duplicate remote operation %q", r.OperationID)
		}
		p.operations[r.OperationID] = cloneRemoteOperation(r)
	}
	for _, n := range s.SeenGrantNonces {
		p.journalNonces[n.Key] = n
	}
	p.publishRemoteSlotsLocked()
	return nil
}
func (p *federationPersistence) saveJournalLocked() error {
	if err := p.initializationError(); err != nil {
		return err
	}
	if p.closed.Load() {
		return errors.New("comlinkbridge: persistence closed")
	}
	if !p.enabled() {
		return nil
	} // Explicit in-memory mode has no restart guarantee.
	snap, seq := p.source.federationSnapshot()
	snap = p.journalSnapshotLocked(snap)
	var err error
	if p.store != nil {
		err = p.store.SaveSnapshot(snap)
	} else {
		err = writeFederationStateJSON(p.statePath(), snap)
	}
	if err != nil {
		// A commit/rename error can itself be uncertain. Block admission until reload;
		// never acknowledge success or silently switch authority to another backend.
		p.failInitialization(fmt.Errorf("remote journal persistence: %w", err))
		return err
	}
	p.recordFullSnapshotLocked(seq)
	p.publishRemoteSlotsLocked()
	return nil
}

// admitOperation atomically admits identity, payload and optional grant nonce in
// the same federation transaction. Existing matching delivery returns its record.
func (p *federationPersistence) admitOperation(r RemoteOperationRecord, nonce *SeenGrantNonce) (RemoteOperationRecord, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.initializationError(); err != nil {
		return RemoteOperationRecord{}, false, err
	}
	if p.journalEnabled() && p.statePath() == "" {
		return RemoteOperationRecord{}, false, errors.New("durable federation admission requires a data directory")
	}
	if prev, ok := p.operations[r.OperationID]; ok {
		if prev.PeerNumber != r.PeerNumber || prev.PeerPublicID != r.PeerPublicID || prev.Direction != r.Direction || prev.Kind != r.Kind || prev.PayloadHash != r.PayloadHash || prev.GrantHash != r.GrantHash || prev.ExpectedGeneration != r.ExpectedGeneration || prev.SwarmID != r.SwarmID || prev.TaskName != r.TaskName || prev.ChildSwarmID != r.ChildSwarmID {
			return RemoteOperationRecord{}, false, ErrRemoteOperationConflict
		}
		return cloneRemoteOperation(prev), false, nil
	}
	if err := state.ValidateOperationRecord(r.OperationRecord); err != nil {
		return RemoteOperationRecord{}, false, err
	}
	if len(p.operations) >= DefaultMsgIDCacheMax*4 {
		return RemoteOperationRecord{}, false, fmt.Errorf("remote operation retention at capacity")
	}
	if nonce != nil {
		// Retain all unresolved nonce bindings even beyond the grant replay horizon.
		retained := make(map[string]bool)
		for _, op := range p.operations {
			if op.Phase != state.OperationConfirmed {
				retained[op.NonceKey] = true
			}
		}
		for key, n := range p.journalNonces {
			if !retained[key] && !n.ExpiresAt.IsZero() && r.CreatedAt.After(n.ExpiresAt.Add(time.Hour)) {
				delete(p.journalNonces, key)
			}
		}
		if _, ok := p.journalNonces[nonce.Key]; ok {
			return RemoteOperationRecord{}, false, ErrRemoteOperationConflict
		}
		if len(p.journalNonces) >= DefaultMsgIDCacheMax {
			return RemoteOperationRecord{}, false, ErrGrantNonceCapacity
		}
		p.journalNonces[nonce.Key] = *nonce
	}
	p.operations[r.OperationID] = cloneRemoteOperation(r)
	if err := p.saveJournalLocked(); err != nil {
		return RemoteOperationRecord{}, false, err
	}
	return cloneRemoteOperation(r), true, nil
}
func (p *federationPersistence) updateOperation(id string, revision uint64, mutate func(*RemoteOperationRecord) error) (RemoteOperationRecord, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.initializationError(); err != nil {
		return RemoteOperationRecord{}, err
	}
	current, ok := p.operations[id]
	if !ok {
		return RemoteOperationRecord{}, errors.New("remote operation not found")
	}
	if current.Revision != revision {
		return RemoteOperationRecord{}, state.ErrOperationConflict
	}
	next := cloneRemoteOperation(current)
	if err := mutate(&next); err != nil {
		return RemoteOperationRecord{}, err
	}
	next.Revision++
	next.UpdatedAt = time.Now().UTC()
	if err := state.ValidateOperationRecord(next.OperationRecord); err != nil {
		return RemoteOperationRecord{}, err
	}
	p.operations[id] = cloneRemoteOperation(next)
	if err := p.saveJournalLocked(); err != nil {
		return RemoteOperationRecord{}, err
	}
	return cloneRemoteOperation(next), nil
}
func (p *federationPersistence) getOperation(id string) (RemoteOperationRecord, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	r, ok := p.operations[id]
	return cloneRemoteOperation(r), ok
}

// RemoteOperation and RemoteOperationsSnapshot expose detached recovery evidence.
// Dispatching after a process restart is explicitly unknown; it is never retried
// merely because a transport acknowledgement is absent.
func (f *PeerSessions) RemoteOperation(id string) (RemoteOperationRecord, bool) {
	return f.persistence.getOperation(id)
}
func (f *PeerSessions) RemoteOperationsSnapshot() []RemoteOperationRecord {
	p := f.persistence
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]RemoteOperationRecord, 0, len(p.operations))
	for _, r := range p.operations {
		out = append(out, cloneRemoteOperation(r))
	}
	return out
}
func (p *federationPersistence) recoverRemoteJournal() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	changed := false
	for id, r := range p.operations {
		if r.Phase == state.OperationIntended && missingDurableTransfer(r) {
			r.Phase = state.OperationQuarantined
			r.Reason = "staged transfer bytes are not durable; reconcile before resend"
			r.Revision++
			r.UpdatedAt = time.Now().UTC()
			p.operations[id] = r
			changed = true
		}
		if r.Phase == state.OperationDispatching {
			r.Phase = state.OperationUnknown
			r.Reason = "process restarted after attempt boundary; reconcile before retry"
			r.Revision++
			r.UpdatedAt = time.Now().UTC()
			p.operations[id] = r
			changed = true
		}
	}
	if changed {
		return p.saveJournalLocked()
	}
	return nil
}

func (o *RemoteOperations) recordDurableNonce(key string, expires, now time.Time) error {
	raw, _ := json.Marshal([]any{key, expires})
	r := RemoteOperationRecord{OperationRecord: state.OperationRecord{FormatVersion: 1, OperationID: remoteOperationID("inbound", "nonce", "nonce", key), Revision: 1, Kind: "grant_nonce", Phase: state.OperationIntended, Actor: "grant_admission", FenceOwner: "federation", RootSwarmID: "grant", SwarmID: "grant", PayloadHash: state.OperationDigest(raw), CreatedAt: now, UpdatedAt: now}, Direction: "inbound", NonceKey: key, NonceExpiresAt: expires.Format(time.RFC3339Nano)}
	_, created, err := o.persistence.admitOperation(r, &SeenGrantNonce{Key: key, ExpiresAt: expires, SeenAt: now})
	if err != nil {
		return err
	}
	if !created {
		return ErrRemoteOperationConflict
	}
	return nil
}

func openRemoteJournalLock(dir string) (*os.File, error) {
	if dir == "" {
		return nil, nil
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(dir, ".federation-journal.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = lockRemoteJournal(file); err != nil {
		file.Close()
		return nil, fmt.Errorf("federation journal already owned: %w", err)
	}
	return file, nil
}
func closeRemoteJournalLock(file *os.File) {
	if file != nil {
		_ = unlockRemoteJournal(file)
		_ = file.Close()
	}
}
