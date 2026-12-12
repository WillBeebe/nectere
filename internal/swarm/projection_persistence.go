package swarm

import (
	"time"
)

func (m *Manager) markDirtyLocked(ls *liveSwarm) {
	ls.dirtySet.MarkAll()
	ls.taskMutationSeq.Add(1)
	ls.dirty.Store(true)
	ls.idxDirty.Store(true)
	ls.lastActivityUnixNano.Store(time.Now().UnixNano())
	ls.refreshLightViewLocked()
	if m != nil {
		if ls.aggregate.Hydrated() {
			m.notifyChange(ls.aggregate.SwarmID(), ls.aggregate.BoardSeq())
		}
		m.signalDirtyFlush()
	}
}

func (m *Manager) markDirtyCursorLocked(ls *liveSwarm, memberName string) {
	ls.dirtySet.MarkMemberCursor(memberName)
	ls.dirty.Store(true)
	ls.idxDirty.Store(true)
	if m != nil {
		if ls.aggregate.Hydrated() {
			m.notifyChange(ls.aggregate.SwarmID(), ls.aggregate.BoardSeq())
		}
		m.signalDirtyFlush()
	}
}

func (m *Manager) markDirtyMemberLocked(ls *liveSwarm, memberName string) {
	ls.dirtySet.MarkMember(memberName)
	ls.dirty.Store(true)
	ls.idxDirty.Store(true)
	ls.lastActivityUnixNano.Store(time.Now().UnixNano())
	ls.refreshLightViewLocked()
	if m != nil {
		if ls.aggregate.Hydrated() {
			m.notifyChange(ls.aggregate.SwarmID(), ls.aggregate.BoardSeq())
		}
		m.signalDirtyFlush()
	}
}

func (m *Manager) scheduleDirtyFlushLocked(ls *liveSwarm) {
	if ls == nil || !ls.aggregate.Hydrated() {
		return
	}
	if ls.dirtySet.All || len(ls.dirtySet.Tasks) > 0 || len(ls.dirtySet.DeletedTasks) > 0 || len(ls.dirtySet.Accords) > 0 || len(ls.dirtySet.DeletedAccords) > 0 {
		ls.taskMutationSeq.Add(1)
	}
	ls.dirty.Store(true)
	ls.idxDirty.Store(true)
	ls.lastActivityUnixNano.Store(time.Now().UnixNano())
	ls.refreshLightViewLocked()
	if m != nil {
		m.notifyChange(ls.aggregate.SwarmID(), ls.aggregate.BoardSeq())
		m.signalDirtyFlush()
	}
}

func (ls *liveSwarm) trimBoardCacheLocked() {
	if len(ls.boardCache) <= MaxBoardCacheEntries {
		return
	}
	trimmed := make([]BoardEntry, MaxBoardCacheEntries)
	copy(trimmed, ls.boardCache[len(ls.boardCache)-MaxBoardCacheEntries:])
	ls.boardCache = trimmed
}

func (ls *liveSwarm) ensureStateStoreLocked() SwarmStateStore {
	if ls.stateStore != nil {
		return ls.stateStore
	}
	ls.stateStore = newFlatFileStateStore(ls.dir)
	return ls.stateStore
}

func (m *Manager) appendBoardLocked(ls *liveSwarm, e BoardEntry) (BoardEntry, error) {
	stStore := ls.ensureStateStoreLocked()
	if ls.sqlState == nil && !ls.boardLoaded {
		_, _ = ls.readBoardLocked()
	}
	e = ls.aggregate.AllocateBoardEntry(e, time.Now().UTC())
	if err := stStore.AppendBoard(e); err != nil {
		return e, err
	}
	ls.lastActivityUnixNano.Store(e.Timestamp.UnixNano())
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, e.Timestamp)
	}
	if ls.boardLoaded || ls.sqlState == nil {
		ls.boardCache = append(ls.boardCache, e)
		ls.trimBoardCacheLocked()
		ls.boardLoaded = true
		ls.boardLoadedAtomic.Store(true)
	}
	anyRelevant := ls.advanceRelevantBoardSeqLocked(e)
	if anyRelevant || ls.aggregate.BoardSeq() == 1 {
		ls.idxDirty.Store(true)
		if m != nil && m.idxSyncCh != nil {
			select {
			case m.idxSyncCh <- struct{}{}:
			default:
			}
		}
	}
	if m != nil && ls.aggregate.Hydrated() {
		m.notifyChange(ls.aggregate.SwarmID(), ls.aggregate.BoardSeq())
	}
	return e, nil
}

// readBoardRLocked reads board entries under ls.mu.RLock() without mutating boardCache.
// Caller MUST guarantee either ls.sqlState != nil or ls.boardLoaded == true.
func (ls *liveSwarm) readBoardRLocked(sinceSeq uint64) ([]BoardEntry, error) {
	if ls.boardLoaded {
		return ls.boardCache, nil
	}
	if ls.sqlState != nil {
		return ls.sqlState.QueryBoard(BoardPageQuery{SinceSeq: sinceSeq, Tail: sinceSeq == 0, Limit: MaxBoardCacheEntries})
	}
	return ls.boardCache, nil
}

func (ls *liveSwarm) readBoardLocked() ([]BoardEntry, error) {
	if ls.boardLoaded {
		return ls.boardCache, nil
	}
	stStore := ls.ensureStateStoreLocked()
	out, err := stStore.QueryBoard(BoardPageQuery{Tail: true, Limit: MaxBoardCacheEntries})
	if err != nil {
		return out, err
	}
	ls.boardCache = out
	ls.trimBoardCacheLocked()
	ls.boardLoaded = true
	ls.boardLoadedAtomic.Store(true)
	return ls.boardCache, nil
}

// flushDirtyLocked persists accumulated row-level dirty entities via SwarmStateStore.
func (ls *liveSwarm) flushDirtyLocked() error {
	return ls.flushDirtyLockedInternal(true)
}

func (ls *liveSwarm) flushDirtyLockedInternal(markIdxDirty bool) error {
	if !ls.aggregate.Hydrated() {
		return nil
	}
	if ls.dirtySet.All || len(ls.dirtySet.Tasks) > 0 || len(ls.dirtySet.DeletedTasks) > 0 || len(ls.dirtySet.Accords) > 0 || len(ls.dirtySet.DeletedAccords) > 0 {
		ls.taskMutationSeq.Add(1)
	}
	ls.refreshLightViewLocked()
	stStore := ls.ensureStateStoreLocked()
	dirty := ls.dirtySet
	if dirty.Empty() {
		dirty = SwarmDirtySet{All: true}
	}
	if err := stStore.SaveDirty(ls.dirtySnapshotLocked(stStore, dirty), dirty); err != nil {
		return err
	}
	ls.dirtySet.Reset()
	ls.dirty.Store(false)
	if markIdxDirty {
		ls.idxDirty.Store(true)
	}
	ls.lastActivityUnixNano.Store(time.Now().UnixNano())
	return nil
}

// persistStateLocked flushes full swarm state via SwarmStateStore (safe for legacy callers such as accords.go).
func (ls *liveSwarm) persistStateLocked() error {
	ls.dirtySet.MarkAll()
	return ls.flushDirtyLockedInternal(true)
}
