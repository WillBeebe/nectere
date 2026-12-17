package swarm

import (
	"errors"
	"fmt"
	"os"
	"slices"
)

func (m *Manager) ensureSnapshotHydrated(ls *liveSwarm) error {
	if m == nil || ls == nil {
		return errors.New("nil swarm")
	}
	ls.mu.RLock()
	hasState := ls.aggregate.Hydrated()
	isActive := ls.active.Load()
	ls.mu.RUnlock()
	if hasState {
		if !isActive {
			m.recordHistoricalLRUHit(ls)
		}
		return nil
	}

	stStore := ls.stateStore
	if stStore == nil {
		ls.mu.Lock()
		stStore = ls.ensureStateStoreLocked()
		ls.mu.Unlock()
	}
	st, loadErr := stStore.LoadSnapshot()
	if loadErr != nil && errors.Is(loadErr, os.ErrNotExist) && stStore.BackendMode() == StoreBackendSQLite {
		ff := newFlatFileStateStore(ls.dir)
		if ffSnap, ffErr := ff.LoadSnapshot(); ffErr == nil && ffSnap != nil && ffSnap.SwarmID != "" {
			st = ffSnap
			loadErr = nil
		}
	}
	if !ls.active.Load() {
		_ = ls.residency.ReleaseIdleDB()
	}
	if loadErr != nil {
		return fmt.Errorf("lazy hydrate snapshot for %q: %w", ls.swarmID, loadErr)
	}
	if st == nil || st.SwarmID == "" {
		return fmt.Errorf("lazy hydrate snapshot for %q: empty state", ls.swarmID)
	}
	normalizeLoadedSnapshot(st)
	rehydrateAccordProposalPolicies(st.SwarmID, st.Accords)

	ls.snapshots.bindSummaries(&m.summaries)
	ls.mu.Lock()
	if !ls.aggregate.Hydrated() {
		ls.aggregate.Restore(st)
		if st.Lineage != nil && st.Lineage.Depth > ls.depth {
			ls.depth = st.Lineage.Depth
		}
		ls.shardedOpts = swarmStoreOpenOpts(st)
		ls.refreshLightViewLocked()
	}
	isActiveNow := ls.active.Load()
	ls.mu.Unlock()
	if !isActiveNow {
		m.recordHistoricalLRUHit(ls)
	}
	return nil
}

func (m *Manager) closeColdSwarmDBIfUnpinned(ls *liveSwarm) {
	if m == nil || ls == nil || ls.active.Load() {
		return
	}
	if ls.residency != nil {
		_ = ls.residency.ReleaseIdleDB()
	}
}

func (ls *liveSwarm) evictHistoricalProjectionLocked() {
	ls.aggregate.Restore(nil)
	ls.snapshots.invalidatePublished()
	ls.resetBoardCacheLocked()
	ls.bbMu.Lock()
	ls.blackboard = nil
	ls.bbMu.Unlock()
	ls.readyCacheKey = ""
	ls.readyCacheMeta = readyTasksCacheKey{}
	ls.readyCache = nil
	ls.vault = nil
	ls.artifacts = nil
}

func (m *Manager) recordHistoricalLRUHit(ls *liveSwarm) {
	if m == nil || ls == nil || ls.active.Load() {
		return
	}
	m.histLRUMu.Lock()
	idx := -1
	for i, cur := range m.histLRU {
		if cur == ls {
			idx = i
			break
		}
	}
	if idx >= 0 {
		if idx != len(m.histLRU)-1 {
			copy(m.histLRU[idx:], m.histLRU[idx+1:])
			m.histLRU[len(m.histLRU)-1] = ls
		}
		m.histLRUMu.Unlock()
		return
	}
	m.histLRU = append(m.histLRU, ls)
	var evicted []*liveSwarm
	if excess := len(m.histLRU) - maxHistoricalSnapshotLRU; excess > 0 {
		evicted = make([]*liveSwarm, excess)
		copy(evicted, m.histLRU[:excess])
		rem := len(m.histLRU) - excess
		copy(m.histLRU[:rem], m.histLRU[excess:])
		clear(m.histLRU[rem:])
		m.histLRU = m.histLRU[:rem]
	}
	m.histLRUMu.Unlock()

	var reenqueue []*liveSwarm
	for _, victim := range evicted {
		if victim == nil || victim == ls || victim.active.Load() {
			continue
		}
		pinned := false
		needCloseIdleStores := false
		victim.mu.Lock()
		resSnap := victim.residency.Snapshot()
		hasOps := victim.aggregate.EnrollmentReservations() > 0 ||
			victim.aggregate.TaskOperationCount() > 0 ||
			victim.aggregate.AccordOperationCount() > 0
		if !victim.active.Load() && !victim.dirty.Load() {
			if resSnap.Borrowers > 0 || hasOps {
				pinned = true
			} else if resSnap.Resident {
				needCloseIdleStores = true
			} else if victim.aggregate.Hydrated() {
				victim.evictHistoricalProjectionLocked()
			}
		} else if !victim.active.Load() && victim.aggregate.Hydrated() {
			pinned = true
		}
		victim.mu.Unlock()

		if needCloseIdleStores {
			_ = victim.residency.MarkClosing()
			victim.mu.Lock()
			resSnap = victim.residency.Snapshot()
			hasOps = victim.aggregate.EnrollmentReservations() > 0 ||
				victim.aggregate.TaskOperationCount() > 0 ||
				victim.aggregate.AccordOperationCount() > 0
			if !victim.active.Load() && !victim.dirty.Load() {
				if resSnap.Borrowers > 0 || resSnap.Resident || hasOps {
					pinned = true
				} else if victim.aggregate.Hydrated() {
					victim.evictHistoricalProjectionLocked()
				}
			} else if !victim.active.Load() && victim.aggregate.Hydrated() {
				pinned = true
			}
			victim.mu.Unlock()
		}
		if pinned {
			reenqueue = append(reenqueue, victim)
		}
	}
	if len(reenqueue) > 0 {
		m.histLRUMu.Lock()
		for _, v := range reenqueue {
			if v == nil || v.active.Load() {
				continue
			}
			if !slices.Contains(m.histLRU, v) {
				// Re-enqueue pinned victims at the front so they remain eligible on next eviction pass.
				m.histLRU = append(m.histLRU, nil)
				copy(m.histLRU[1:], m.histLRU[:len(m.histLRU)-1])
				m.histLRU[0] = v
			}
		}
		m.histLRUMu.Unlock()
	}
}

func (m *Manager) getLiveShallow(swarmID string) (*liveSwarm, error) {
	ls, err := m.getLiveRaw(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureSnapshotHydrated(ls); err != nil {
		return nil, err
	}
	return ls, nil
}

// getLive returns liveSwarm and guarantees its NexumStores, KeyVault, and ArtifactStore are hydrated.
func (m *Manager) getLive(swarmID string) (*liveSwarm, error) {
	ls, err := m.getLiveShallow(swarmID)
	if err != nil {
		return nil, err
	}
	if err := m.ensureHydrated(ls); err != nil {
		return nil, err
	}
	return ls, nil
}

// lockHydrated acquires ls.mu.Lock() and re-hydrates in a loop if LRU eviction evicted its records.
func (m *Manager) lockHydrated(ls *liveSwarm) error {
	if ls == nil {
		return errors.New("nil swarm")
	}
	ls.mu.Lock()
	for !ls.aggregate.Hydrated() {
		ls.mu.Unlock()
		if err := m.ensureSnapshotHydrated(ls); err != nil {
			return err
		}
		ls.mu.Lock()
	}
	return nil
}

// ensureStateLocked guarantees ls.aggregate.Hydrated() when caller already holds ls.mu.Lock();
// on error, ls.mu remains locked so callers using defer ls.mu.Unlock() stay balanced.
func (m *Manager) ensureStateLocked(ls *liveSwarm) error {
	if ls == nil {
		return errors.New("nil swarm")
	}
	for !ls.aggregate.Hydrated() {
		ls.mu.Unlock()
		err := m.ensureSnapshotHydrated(ls)
		ls.mu.Lock()
		if err != nil {
			return err
		}
	}
	return nil
}

// rlockHydrated acquires ls.mu.RLock() and guarantees ls.aggregate.Hydrated() against concurrent LRU eviction.
func (m *Manager) rlockHydrated(ls *liveSwarm) error {
	if ls == nil {
		return errors.New("nil swarm")
	}
	for {
		ls.mu.RLock()
		if ls.aggregate.Hydrated() {
			return nil
		}
		ls.mu.RUnlock()
		if err := m.ensureSnapshotHydrated(ls); err != nil {
			return err
		}
	}
}
