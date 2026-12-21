package swarm

import (
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

// EnvSyncFlush forces synchronous in-lock SaveDirty persistence under ls.mu
// when set to "1" (rollback escape hatch for off-lock flushing).
const EnvSyncFlush = "NECTERE_SYNC_FLUSH"

func syncFlushEnabled() bool {
	return strings.TrimSpace(os.Getenv(EnvSyncFlush)) == "1"
}

type flushTicketOutcome struct {
	err         error
	failedDirty SwarmDirtySet
	hasFailed   bool
	recordFari  bool
}

type dirtyFlushTicket struct {
	seq          uint64
	stStore      SwarmStateStore
	snap         *SwarmSnapshot
	dirty        SwarmDirtySet
	markIdxDirty bool
	recordFari   bool
	done         chan flushTicketOutcome
}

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
		if ls.batchFlushDepth.Load() == 0 {
			m.signalDirtyFlush()
		}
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
		if ls.batchFlushDepth.Load() == 0 {
			m.signalDirtyFlush()
		}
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
		if ls.batchFlushDepth.Load() == 0 {
			m.signalDirtyFlush()
		}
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
		if ls.batchFlushDepth.Load() == 0 {
			m.signalDirtyFlush()
		}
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

// prepareFlushTicketLocked snapshots dirty projection state and enqueues a
// monotonic flush ticket while ls.mu is held. Dirty flags are cleared
// optimistically AFTER incrementing flushPendingCount so concurrent mutations
// accumulate cleanly into a fresh dirtySet while SaveDirty runs off-lock.
func (ls *liveSwarm) prepareFlushTicketLocked(requireDirty, markIdxDirty bool) *dirtyFlushTicket {
	if !ls.aggregate.Hydrated() {
		return nil
	}
	if requireDirty && !ls.dirty.Load() && ls.dirtySet.Empty() {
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
	ls.flushPendingCount.Add(1)
	ls.dirtySet.Reset()
	ls.dirty.Store(false)
	ls.flushSeq++
	t := &dirtyFlushTicket{
		seq:          ls.flushSeq,
		stStore:      stStore,
		snap:         snap,
		dirty:        dirty,
		markIdxDirty: markIdxDirty,
		recordFari:   ls.fariState != nil,
		done:         make(chan flushTicketOutcome, 1),
	}
	ls.flushQueueMu.Lock()
	ls.flushQueue = append(ls.flushQueue, t)
	ls.flushQueueMu.Unlock()
	return t
}

// drainFlushQueue executes all queued flush tickets under per-swarm flushMu in
// strictly monotonic flushSeq order without ever acquiring ls.mu. Each ticket's
// outcome is sent on its buffered done channel before returning so callers
// holding ls.mu can never deadlock waiting on another goroutine to acquire ls.mu.
func (ls *liveSwarm) drainFlushQueue() {
	ls.flushMu.Lock()
	defer ls.flushMu.Unlock()

	for {
		ls.flushQueueMu.Lock()
		if len(ls.flushQueue) == 0 {
			ls.flushQueueMu.Unlock()
			return
		}
		batch := ls.flushQueue
		ls.flushQueue = nil
		ls.flushQueueMu.Unlock()

		// A later full-snapshot ticket (All=true) for the same store supersedes
		// earlier queued tickets in this batch, skipping redundant disk writes
		// while preserving monotonic flushSeq ordering.
		startIdx := 0
		for i := len(batch) - 1; i > 0; i-- {
			if batch[i].dirty.All && batch[i].stStore == batch[0].stStore {
				startIdx = i
				break
			}
		}
		superseded := batch[:startIdx]
		runBatch := batch[startIdx:]

		for idx, t := range runBatch {
			if prev := ls.lastFlushedSeq.Load(); t.seq <= prev {
				t.done <- flushTicketOutcome{}
				if idx == 0 {
					for _, s := range superseded {
						s.done <- flushTicketOutcome{}
					}
				}
				continue
			}

			start := time.Now()
			err := t.stStore.SaveDirty(t.snap, t.dirty)
			dur := time.Since(start)
			if ls.sqlState != nil && !ls.active.Load() && ls.residency != nil {
				_ = ls.residency.ReleaseIdleDB()
			}
			if !telemetry.IsDisabled() {
				telemetry.Default().Nexum.ObserveFlushDirty(dur, err)
			}
			if err != nil {
				t.done <- flushTicketOutcome{err: err, failedDirty: t.dirty, hasFailed: true}
				if idx == 0 {
					for _, s := range superseded {
						s.done <- flushTicketOutcome{err: err, failedDirty: s.dirty, hasFailed: true}
					}
				}
				continue
			}
			ls.lastFlushedSeq.Store(t.seq)
			if t.markIdxDirty {
				ls.idxDirty.Store(true)
			}
			ls.lastActivityUnixNano.Store(time.Now().UnixNano())
			t.done <- flushTicketOutcome{recordFari: t.recordFari}
			if idx == 0 {
				for _, s := range superseded {
					if s.markIdxDirty {
						ls.idxDirty.Store(true)
					}
					s.done <- flushTicketOutcome{recordFari: s.recordFari}
				}
			}
		}
	}
}

func (ls *liveSwarm) applyTicketOutcomeLocked(t *dirtyFlushTicket, out flushTicketOutcome) {
	if out.err == nil && out.recordFari {
		ls.recordFariStateLocked(t.snap, t.dirty)
	}
	if out.hasFailed {
		ls.dirtySet.RestoreFailed(out.failedDirty)
		ls.dirty.Store(true)
	}
}

// flushDirty snapshots under ls.mu and persists outside ls.mu under per-swarm
// flushMu with monotonic flushSeq ordering (falling back to synchronous in-lock
// flush when NECTERE_SYNC_FLUSH=1 is set).
func (ls *liveSwarm) flushDirty(markIdxDirty bool) error {
	return ls.flushDirtyWithMode(false, markIdxDirty)
}

// flushDirtyIfNeeded skips creating a new full-snapshot ticket when nothing is
// dirty, while still draining any in-flight queued tickets as a durability barrier.
func (ls *liveSwarm) flushDirtyIfNeeded(markIdxDirty bool) error {
	return ls.flushDirtyWithMode(true, markIdxDirty)
}

func (ls *liveSwarm) flushDirtyWithMode(requireDirty, markIdxDirty bool) error {
	if syncFlushEnabled() {
		ls.mu.Lock()
		defer ls.mu.Unlock()
		if requireDirty && !ls.dirty.Load() && ls.dirtySet.Empty() {
			return nil
		}
		return ls.flushDirtyLockedInternal(markIdxDirty)
	}
	ls.mu.Lock()
	ticket := ls.prepareFlushTicketLocked(requireDirty, markIdxDirty)
	ls.mu.Unlock()
	if ticket == nil {
		if ls.flushPendingCount.Load() > 0 {
			ls.drainFlushQueue()
		}
		return nil
	}
	ls.drainFlushQueue()
	out := <-ticket.done
	if out.hasFailed || (out.err == nil && out.recordFari) {
		ls.mu.Lock()
		ls.applyTicketOutcomeLocked(ticket, out)
		ls.mu.Unlock()
	}
	ls.flushPendingCount.Add(-1)
	return out.err
}

// flushDirtyLocked persists accumulated row-level dirty entities via SwarmStateStore
// for callers that already hold ls.mu.Lock().
func (ls *liveSwarm) flushDirtyLocked() error {
	return ls.flushDirtyLockedInternal(true)
}

func (ls *liveSwarm) flushDirtyLockedInternal(markIdxDirty bool) error {
	ticket := ls.prepareFlushTicketLocked(false, markIdxDirty)
	if ticket == nil {
		return nil
	}
	ls.drainFlushQueue()
	out := <-ticket.done
	ls.applyTicketOutcomeLocked(ticket, out)
	ls.flushPendingCount.Add(-1)
	return out.err
}

// persistStateLocked flushes full swarm state via SwarmStateStore (safe for legacy callers such as accords.go).
func (ls *liveSwarm) persistStateLocked() error {
	ls.dirtySet.MarkAll()
	return ls.flushDirtyLockedInternal(true)
}
