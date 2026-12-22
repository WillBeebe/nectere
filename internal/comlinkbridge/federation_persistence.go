package comlinkbridge

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	statebackend "github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// federationSnapshotSource exposes detached values, never the facade or mutable
// owner fields. Snapshot lock order is sessions -> remote operations.
type federationSnapshotSource interface {
	federationSnapshot() (persistedFederationState, uint64)
}
type federationPersistenceConfig struct {
	statePath string
	hasSQL    bool
}
type federationInitializationFailure struct{ err error }

// federationPersistence is the single owner of the backing store and ordering
// metadata for both session and operation projections. Its lock is always
// outermost: persistence -> sessions -> operations. Mutators never enter it
// while holding a state lock. This preserves the existing point/full ordering;
// journal writes use the same owner and transaction as nonce admission.
type federationPersistence struct {
	initializationFailure                                                   atomic.Pointer[federationInitializationFailure]
	mu                                                                      sync.Mutex
	source                                                                  federationSnapshotSource
	journalPermit                                                           atomic.Pointer[statebackend.JournalPermit]
	remoteSlots                                                             atomic.Pointer[remoteSlotView]
	journalLock                                                             *os.File
	journalMetadata                                                         *state.CompatibilityMetadata
	operations                                                              map[string]RemoteOperationRecord
	journalNonces                                                           map[string]SeenGrantNonce
	store                                                                   federationStore
	backend                                                                 string
	config                                                                  atomic.Pointer[federationPersistenceConfig]
	closed                                                                  atomic.Bool
	revision                                                                atomic.Uint64
	lastPersistedSeq, lastFullSnapshotSeq, maxPointPersistSeq               uint64
	circuitPersistSeq, dispatchPersistSeq, childPersistSeq, noncePersistSeq map[string]uint64
}

func (p *federationPersistence) initializationError() error {
	if p == nil {
		return fmt.Errorf("comlinkbridge: persistence unavailable")
	}
	if failure := p.initializationFailure.Load(); failure != nil {
		return failure.err
	}
	return nil
}
func (p *federationPersistence) failInitialization(err error) {
	if err != nil {
		p.initializationFailure.Store(&federationInitializationFailure{err})
	}
}

func newFederationPersistence(path, backend string, store federationStore) *federationPersistence {
	p := &federationPersistence{operations: make(map[string]RemoteOperationRecord), journalNonces: make(map[string]SeenGrantNonce), store: store, backend: backend, childPersistSeq: make(map[string]uint64), noncePersistSeq: make(map[string]uint64)}
	p.config.Store(&federationPersistenceConfig{path, store != nil})
	return p
}
func (p *federationPersistence) nextRevision() uint64 { return p.revision.Add(1) }
func (p *federationPersistence) hasSQL() bool {
	return p != nil && p.initializationError() == nil && !p.closed.Load() && p.config.Load().hasSQL
}
func (p *federationPersistence) enabled() bool {
	return p != nil && p.initializationError() == nil && !p.closed.Load() && (p.config.Load().hasSQL || p.config.Load().statePath != "")
}
func (p *federationPersistence) statePath() string { return p.config.Load().statePath }
func (p *federationPersistence) persistFreshSnapshot() {
	if !p.enabled() {
		return
	}
	snap, seq := p.source.federationSnapshot()
	p.persistSnapshot(snap, seq)
}
func (p *federationPersistence) persistFallbackJSONLocked() {
	if p.closed.Load() {
		return
	}
	path := p.config.Load().statePath
	if path == "" {
		return
	}
	snap, seq := p.source.federationSnapshot()
	if seq == 0 {
		return
	}
	snap = p.journalSnapshotLocked(snap)
	if err := writeFederationStateJSON(path, snap); err != nil {
		log.Printf("[comlinkbridge/federation] %v", err)
		return
	}
	p.recordFullSnapshotLocked(seq)
}
func (p *federationPersistence) setStateDir(dir string) error {
	permit, err := statebackend.ConfiguredJournal(context.Background(), dir)
	if err != nil {
		return err
	}
	if err := checkFederationWritableCompatibility(dir); err != nil {
		return err
	}
	if err := checkFederationBackendAuthority(dir, p.backend); err != nil {
		return err
	}
	dir = filepath.Clean(dir)
	path := filepath.Join(dir, FederationStateFilename)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed.Load() {
		return nil
	}
	if len(p.operations) > 0 && path != p.statePath() {
		return fmt.Errorf("cannot relocate federation authority with retained durable operations")
	}
	if permit != nil && (p.journalLock == nil || path != p.statePath()) {
		file, err := openRemoteJournalLock(dir)
		if err != nil {
			return err
		}
		closeRemoteJournalLock(p.journalLock)
		p.journalLock = file
	}
	p.journalPermit.Store(permit)
	clear(p.operations)
	clear(p.journalNonces)
	if p.store != nil {
		_ = p.store.Close()
	}
	p.store = openFederationStoreIfSQLite(dir, path, p.backend)
	if p.store == nil && federationStoreBackendFromEnv(p.backend) == FederationStoreSQLite && hasFederationDurability(dir) {
		err := fmt.Errorf("durable federation store unavailable; refusing JSON fallback")
		p.failInitialization(err)
		return err
	}
	p.lastPersistedSeq, p.lastFullSnapshotSeq, p.maxPointPersistSeq = 0, 0, 0
	clear(p.childPersistSeq)
	clear(p.noncePersistSeq)
	p.config.Store(&federationPersistenceConfig{path, p.store != nil})
	p.initializationFailure.Store(nil)
	return nil
}
func (p *federationPersistence) loadSnapshot() (persistedFederationState, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.store != nil {
		snap, err := p.store.LoadAll()
		if err == nil {
			err = p.restoreJournalLocked(snap)
		}
		return snap, err
	}
	var snap persistedFederationState
	path := p.config.Load().statePath
	if path == "" {
		return snap, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return snap, err
	}
	if err = json.Unmarshal(raw, &snap); err != nil {
		return snap, fmt.Errorf("decode %s: %w", path, err)
	}
	if err := p.restoreJournalLocked(snap); err != nil {
		return snap, err
	}
	return snap, nil
}
func (p *federationPersistence) Close() {
	if p == nil || p.closed.Swap(true) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.store != nil {
		_ = p.store.Close()
		p.store = nil
	}
	closeRemoteJournalLock(p.journalLock)
	p.journalLock = nil
}

// Persistence ordering invariant (lock order: persistence -> sessions -> operations):
// Point SQLite ops skip only when seq <= lastFullSnapshotSeq || seq <= keySeq[k], so distinct-key
// concurrent writes are never dropped while stale same-key ops cannot overwrite newer state.
// Full snapshots skip when seq <= lastFullSnapshotSeq, and rebuild through the snapshot port if seq < maxPointPersistSeq.
func (f *federationPersistence) persistSnapshot(snap persistedFederationState, seq uint64) {
	if seq == 0 || f.initializationError() != nil || f.closed.Load() {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if seq <= f.lastFullSnapshotSeq {
		return
	}
	if f.store != nil {
		if seq < f.maxPointPersistSeq {
			snap, seq = f.source.federationSnapshot()
			if seq == 0 {
				return
			}
		}
		snap = f.journalSnapshotLocked(snap)
		if err := f.store.SaveSnapshot(snap); err != nil {
			log.Printf("[comlinkbridge/federation] persist sqlite snapshot failed: %v", err)
			return
		}
		f.recordFullSnapshotLocked(seq)
		return
	}
	path := f.config.Load().statePath
	if path == "" {
		return
	}
	snap = f.journalSnapshotLocked(snap)
	if err := writeFederationStateJSON(path, snap); err != nil {
		log.Printf("[comlinkbridge/federation] %v", err)
		return
	}
	f.recordFullSnapshotLocked(seq)
}

func (f *federationPersistence) persistCircuitPointOrSnapshot(pc persistedCircuit, deleted bool, snap persistedFederationState, seq uint64) {
	if seq == 0 {
		return
	}
	f.mu.Lock()
	if seq <= f.lastFullSnapshotSeq || seq <= f.circuitPersistSeq[pc.PeerNumber] {
		f.mu.Unlock()
		return
	}
	if cps, ok := f.store.(circuitPointStore); ok && cps != nil {
		var err error
		if deleted {
			err = cps.DeleteCircuit(pc.PeerNumber)
		} else {
			err = cps.UpsertCircuit(pc)
		}
		if err == nil {
			if f.circuitPersistSeq == nil {
				f.circuitPersistSeq = make(map[string]uint64, 8)
			}
			f.circuitPersistSeq[pc.PeerNumber] = seq
			if seq > f.maxPointPersistSeq {
				f.maxPointPersistSeq = seq
			}
			if seq > f.lastPersistedSeq {
				f.lastPersistedSeq = seq
			}
			f.mu.Unlock()
			return
		}
		log.Printf("[comlinkbridge/federation] persist sqlite circuit point op %q failed (%v); falling back to snapshot", pc.PeerNumber, err)
	}
	f.mu.Unlock()
	if snap.Version == 0 && f.source != nil {
		snap, seq = f.source.federationSnapshot()
	}
	f.persistSnapshot(snap, seq)
}

func (f *federationPersistence) persistDispatchPointOrSnapshot(rec RemoteDispatchRecord, deleted bool, snap persistedFederationState, seq uint64) {
	if seq == 0 {
		return
	}
	dk := dispatchKey(rec.SwarmID, rec.TaskName, rec.MemberName)
	f.mu.Lock()
	if seq <= f.lastFullSnapshotSeq || seq <= f.dispatchPersistSeq[dk] {
		f.mu.Unlock()
		return
	}
	if dps, ok := f.store.(dispatchPointStore); ok && dps != nil {
		var err error
		if deleted {
			err = dps.DeleteDispatch(dk)
		} else {
			err = dps.UpsertDispatch(rec)
		}
		if err == nil {
			if f.dispatchPersistSeq == nil {
				f.dispatchPersistSeq = make(map[string]uint64, 16)
			}
			f.dispatchPersistSeq[dk] = seq
			if seq > f.maxPointPersistSeq {
				f.maxPointPersistSeq = seq
			}
			if seq > f.lastPersistedSeq {
				f.lastPersistedSeq = seq
			}
			f.mu.Unlock()
			return
		}
		log.Printf("[comlinkbridge/federation] persist sqlite dispatch point op failed (%v); falling back to snapshot", err)
	}
	f.mu.Unlock()
	f.persistSnapshot(snap, seq)
}

func (f *federationPersistence) recordFullSnapshotLocked(seq uint64) {
	if seq > f.lastFullSnapshotSeq {
		f.lastFullSnapshotSeq = seq
	}
	if seq > f.lastPersistedSeq {
		f.lastPersistedSeq = seq
	}
	for k, v := range f.circuitPersistSeq {
		if v <= f.lastFullSnapshotSeq {
			delete(f.circuitPersistSeq, k)
		}
	}
	for k, v := range f.dispatchPersistSeq {
		if v <= f.lastFullSnapshotSeq {
			delete(f.dispatchPersistSeq, k)
		}
	}
	for k, v := range f.childPersistSeq {
		if v <= f.lastFullSnapshotSeq {
			delete(f.childPersistSeq, k)
		}
	}
	for k, v := range f.noncePersistSeq {
		if v <= f.lastFullSnapshotSeq {
			delete(f.noncePersistSeq, k)
		}
	}
}

func (f *federationPersistence) persistChildUpsert(rec RemoteChildRecord, seq uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if seq <= f.lastFullSnapshotSeq || seq <= f.childPersistSeq[rec.ChildSwarmID] {
		return
	}
	if f.store == nil {
		f.persistFallbackJSONLocked()
		return
	}
	if err := f.store.UpsertChild(rec); err != nil {
		log.Printf("[comlinkbridge/federation] persist sqlite child upsert %q failed: %v", rec.ChildSwarmID, err)
		return
	}
	if f.childPersistSeq == nil {
		f.childPersistSeq = make(map[string]uint64)
	}
	f.childPersistSeq[rec.ChildSwarmID] = seq
	if seq > f.maxPointPersistSeq {
		f.maxPointPersistSeq = seq
	}
	if seq > f.lastPersistedSeq {
		f.lastPersistedSeq = seq
	}
}

func (f *federationPersistence) persistChildDelete(childSwarmID string, seq uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if seq <= f.lastFullSnapshotSeq || seq <= f.childPersistSeq[childSwarmID] {
		return
	}
	if f.store == nil {
		f.persistFallbackJSONLocked()
		return
	}
	if err := f.store.DeleteChild(childSwarmID); err != nil {
		log.Printf("[comlinkbridge/federation] persist sqlite child delete %q failed: %v", childSwarmID, err)
		return
	}
	if f.childPersistSeq == nil {
		f.childPersistSeq = make(map[string]uint64)
	}
	f.childPersistSeq[childSwarmID] = seq
	if seq > f.maxPointPersistSeq {
		f.maxPointPersistSeq = seq
	}
	if seq > f.lastPersistedSeq {
		f.lastPersistedSeq = seq
	}
}

func (f *federationPersistence) persistNonceRecord(gn SeenGrantNonce, evictedKey string, prunedKeys []string, pruneBefore time.Time, seq uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if seq <= f.lastFullSnapshotSeq {
		return
	}
	if f.store == nil {
		f.persistFallbackJSONLocked()
		return
	}
	if f.noncePersistSeq == nil {
		f.noncePersistSeq = make(map[string]uint64)
	}
	updated := false
	if len(prunedKeys) > 0 {
		if len(prunedKeys) > 32 && !pruneBefore.IsZero() && seq >= f.maxPointPersistSeq {
			if _, err := f.store.PruneExpiredNonces(pruneBefore); err != nil {
				log.Printf("[comlinkbridge/federation] persist sqlite prune expired nonces failed: %v", err)
			} else {
				for _, pk := range prunedKeys {
					if seq > f.noncePersistSeq[pk] {
						f.noncePersistSeq[pk] = seq
					}
				}
				updated = true
			}
		} else {
			for _, pk := range prunedKeys {
				if seq <= f.noncePersistSeq[pk] {
					continue
				}
				if err := f.store.DeleteNonce(pk); err != nil {
					log.Printf("[comlinkbridge/federation] persist sqlite nonce prune delete %q failed: %v", pk, err)
					continue
				}
				f.noncePersistSeq[pk] = seq
				updated = true
			}
		}
	}
	if evictedKey != "" && seq > f.noncePersistSeq[evictedKey] {
		if err := f.store.DeleteNonce(evictedKey); err != nil {
			log.Printf("[comlinkbridge/federation] persist sqlite nonce evict %q failed: %v", evictedKey, err)
		} else {
			f.noncePersistSeq[evictedKey] = seq
			updated = true
		}
	}
	if seq > f.noncePersistSeq[gn.Key] {
		if err := f.store.RecordNonce(gn); err != nil {
			log.Printf("[comlinkbridge/federation] persist sqlite nonce record %q failed: %v", gn.Key, err)
		} else {
			f.noncePersistSeq[gn.Key] = seq
			updated = true
		}
	}
	if updated {
		if seq > f.maxPointPersistSeq {
			f.maxPointPersistSeq = seq
		}
		if seq > f.lastPersistedSeq {
			f.lastPersistedSeq = seq
		}
	}
}
