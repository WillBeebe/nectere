package collaboration

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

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
