package swarm

import (
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/state"
)

func (m *Manager) markDirtyLocked(ls *liveSwarm) {
	if m != nil {
		ls.snapshots.bindSummaries(&m.summaries)
	}
	ls.snapshots.invalidatePublished()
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
	if m != nil {
		ls.snapshots.bindSummaries(&m.summaries)
	}
	ls.snapshots.invalidatePublished()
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
	if m != nil {
		ls.snapshots.bindSummaries(&m.summaries)
	}
	ls.snapshots.invalidatePublished()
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
	if m != nil {
		ls.snapshots.bindSummaries(&m.summaries)
	}
	ls.snapshots.invalidatePublished()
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

func (ls *liveSwarm) resetBoardCacheLocked() {
	ls.boardCache = nil
	ls.boardBuf = nil
	ls.boardHead = 0
	ls.boardLoaded = false
	ls.boardLoadedAtomic.Store(false)
}

func (ls *liveSwarm) trimBoardCacheLocked() {
	if len(ls.boardCache) <= MaxBoardCacheEntries {
		return
	}
	tail := ls.boardCache[len(ls.boardCache)-MaxBoardCacheEntries:]
	if len(ls.boardBuf) < MaxBoardCacheEntries+boardCacheRingSlack {
		ls.boardBuf = make([]BoardEntry, MaxBoardCacheEntries+boardCacheRingSlack)
	} else {
		clear(ls.boardBuf[MaxBoardCacheEntries:])
	}
	copy(ls.boardBuf[:MaxBoardCacheEntries], tail)
	ls.boardHead = 0
	ls.boardCache = ls.boardBuf[:MaxBoardCacheEntries]
}

// appendBoardCacheLocked appends e into the bounded 512-entry LRU boardCache using
// a fixed-capacity in-place sliding ring buffer (0 B/post, 0 allocs/post past 512 entries)
// while keeping ls.boardCache[0..len-1] contiguous and chronologically ordered.
func (ls *liveSwarm) appendBoardCacheLocked(e BoardEntry) {
	if len(ls.boardCache) < MaxBoardCacheEntries {
		if len(ls.boardCache) == cap(ls.boardCache) && cap(ls.boardCache) > 0 {
			nextCap := cap(ls.boardCache) * 2
			if nextCap > MaxBoardCacheEntries {
				nextCap = MaxBoardCacheEntries
			}
			grown := make([]BoardEntry, len(ls.boardCache), nextCap)
			copy(grown, ls.boardCache)
			ls.boardCache = grown
		}
		ls.boardCache = append(ls.boardCache, e)
		return
	}
	const ringSize = MaxBoardCacheEntries + boardCacheRingSlack
	if len(ls.boardBuf) < ringSize {
		ls.boardBuf = make([]BoardEntry, ringSize)
		copy(ls.boardBuf[:MaxBoardCacheEntries], ls.boardCache[len(ls.boardCache)-MaxBoardCacheEntries:])
		ls.boardHead = 0
	} else if ls.boardHead >= boardCacheRingSlack {
		copy(ls.boardBuf[:MaxBoardCacheEntries], ls.boardBuf[ls.boardHead:ls.boardHead+MaxBoardCacheEntries])
		clear(ls.boardBuf[MaxBoardCacheEntries : ls.boardHead+MaxBoardCacheEntries])
		ls.boardHead = 0
	}
	// Zero the evicted oldest slot immediately so its strings/maps become GC-eligible.
	ls.boardBuf[ls.boardHead] = BoardEntry{}
	ls.boardBuf[ls.boardHead+MaxBoardCacheEntries] = e
	ls.boardHead++
	ls.boardCache = ls.boardBuf[ls.boardHead : ls.boardHead+MaxBoardCacheEntries]
}

func (ls *liveSwarm) ensureStateStoreLocked() SwarmStateStore {
	if ls.stateStore != nil {
		return ls.stateStore
	}
	ls.stateStore = newFlatFileStateStore(ls.dir)
	return ls.stateStore
}

func (m *Manager) appendBoardLocked(ls *liveSwarm, e BoardEntry) (BoardEntry, error) {
	if m != nil {
		ls.snapshots.bindSummaries(&m.summaries)
	}
	stStore := ls.ensureStateStoreLocked()
	if ls.sqlState == nil && !ls.boardLoaded {
		_, _ = ls.readBoardLocked()
	}
	ls.snapshots.invalidatePublished()
	e = ls.aggregate.AllocateBoardEntry(e, time.Now().UTC())
	if err := stStore.AppendBoard(e); err != nil {
		return e, err
	}
	if ls.boardChanged != nil {
		close(ls.boardChanged)
		ls.boardChanged = nil
	}
	ls.lastActivityUnixNano.Store(e.Timestamp.UnixNano())
	if ls.treeTracker != nil {
		ls.treeTracker.touchSubtreeActivity(ls.swarmID, e.Timestamp)
	}
	if ls.boardLoaded || ls.sqlState == nil {
		ls.appendBoardCacheLocked(e)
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
		m.jevEnqueueBoardLifecycleLocked(ls, e)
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
		out, err := ls.sqlState.QueryBoard(BoardPageQuery{SinceSeq: sinceSeq, Tail: sinceSeq == 0, Limit: MaxBoardCacheEntries})
		if !ls.active.Load() && ls.residency != nil {
			_ = ls.residency.ReleaseIdleDB()
		}
		return out, err
	}
	return ls.boardCache, nil
}

func (ls *liveSwarm) readBoardLocked() ([]BoardEntry, error) {
	if ls.boardLoaded {
		return ls.boardCache, nil
	}
	stStore := ls.ensureStateStoreLocked()
	out, err := stStore.QueryBoard(BoardPageQuery{Tail: true, Limit: MaxBoardCacheEntries})
	if ls.sqlState != nil && !ls.active.Load() && ls.residency != nil {
		_ = ls.residency.ReleaseIdleDB()
	}
	if err != nil {
		return out, err
	}
	ls.boardCache = out
	ls.boardHead = 0
	ls.trimBoardCacheLocked()
	ls.boardLoaded = true
	ls.boardLoadedAtomic.Store(true)
	return ls.boardCache, nil
}

//go:generate go run ./projectiongen

// Each true fact raises its note by one octave in state_dirty_projection.fari.
// Only an explicit "rows" response can omit unchanged records.
func (ls *liveSwarm) dirtySnapshotLocked(store SwarmStateStore, dirty SwarmDirtySet) *SwarmSnapshot {
	notes := []uint16{1, 3, 5}
	if writer, ok := store.(state.SelectiveDirtySnapshotWriter); ok {
		notes[0] = 8
		if writer.SupportsSelectiveDirtySnapshot() {
			notes[1] = 10
		}
	}
	if dirty.All {
		notes[2] = 12
	}
	if choice, err := DirtySnapshotChoice(notes); err == nil && choice == "rows" {
		return ls.aggregate.DirtySnapshot(dirty)
	}
	return ls.snapshotLocked()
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
	snap := ls.dirtySnapshotLocked(stStore, dirty)
	err := stStore.SaveDirty(snap, dirty)
	if ls.sqlState != nil && !ls.active.Load() && ls.residency != nil {
		_ = ls.residency.ReleaseIdleDB()
	}
	if err != nil {
		return err
	}
	ls.recordFariStateLocked(snap, dirty)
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
