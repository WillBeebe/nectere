package collaboration

import (
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

// AllocateBoardSequence retains the existing allocate-before-append behavior.
// Durable acknowledgement/rollback is the separate P20 change. Caller holds the aggregate lock.
func AllocateBoardSequence(st *model.SwarmSnapshot, e model.BoardEntry, now time.Time) model.BoardEntry {
	st.BoardSeq++
	e.Seq = st.BoardSeq
	if e.Timestamp.IsZero() {
		e.Timestamp = now
	}
	return e
}

// AdvanceReadCursor atomically advances both cursors and clears a satisfied pending wake.
func AdvanceReadCursor(mem *model.MemberRecord, seq uint64) (changed, pendingCleared bool) {
	if mem == nil || seq == 0 {
		return
	}
	if seq > mem.LastReadSeq {
		mem.LastReadSeq = seq
		changed = true
	}
	if seq > mem.LastSeenPromptSeq {
		mem.LastSeenPromptSeq = seq
		changed = true
	}
	if mem.PendingWakeSeq > 0 && mem.PendingWakeSeq <= mem.LastReadSeq {
		mem.PendingWakeSeq = 0
		changed = true
		pendingCleared = true
	}
	return
}
