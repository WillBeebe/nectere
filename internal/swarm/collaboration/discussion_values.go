package collaboration

import (
	"fmt"
	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration/boardpolicy"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func NormalizeChannelName(raw string) string { return boardpolicy.NormalizeChannelName(raw) }

func NormalizeThreadID(raw string) string { return model.SanitizeName(raw) }

func NormalizeBoardIntent(raw string) (string, error) {
	switch intent := strings.ToLower(strings.TrimSpace(raw)); intent {
	case "", BoardIntentFYI, BoardIntentContract, BoardIntentRequestReply, BoardIntentCritique:
		return intent, nil
	case "status":
		return BoardIntentFYI, nil
	case "handoff":
		return BoardIntentContract, nil
	case "question":
		return BoardIntentRequestReply, nil
	case "blocker":
		return BoardIntentCritique, nil
	default:
		return "", fmt.Errorf("invalid board intent %q (want fyi, contract, request_reply, critique, or alias status, handoff, question, blocker)", raw)
	}
}

func EntryMetaField(direct, metaKey string, meta map[string]string, norm func(string) string) string {
	if v := norm(direct); v != "" {
		return v
	}
	return norm(meta[metaKey])
}

func EntryChannel(e BoardEntry) string { return boardpolicy.EntryChannel(e) }

func EntryThreadID(e BoardEntry) string {
	return EntryMetaField(e.ThreadID, "thread_id", e.Meta, NormalizeThreadID)
}

func EntryIntent(e BoardEntry) string {
	return EntryMetaField(e.Intent, "intent", e.Meta, func(s string) string { return strings.ToLower(strings.TrimSpace(s)) })
}

func EntryTTLHops(e BoardEntry) (int, bool) {
	if e.TTLHops > 0 {
		return e.TTLHops, true
	}
	if raw := strings.TrimSpace(e.Meta["ttl_hops"]); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil {
			return parsed, true
		}
	}
	if EntryThreadID(e) != "" || EntryIntent(e) != "" {
		return e.TTLHops, true
	}
	return 0, false
}

func IsSilentEntry(e BoardEntry) bool { return boardpolicy.IsSilentEntry(e) }

func DefaultMemberSubscriptions(extra ...string) []string {
	return boardpolicy.DefaultMemberSubscriptions(extra...)
}

func NormalizeSubscriptions(in []string) []string { return boardpolicy.NormalizeSubscriptions(in) }

func IsTerminalTaskStatus(status string) bool { return boardpolicy.IsTerminalTaskStatus(status) }

func TaskRefsName(t *TaskRecord, target string) bool { return boardpolicy.TaskRefsName(t, target) }

func ClampTTLHops(v int) int { return min(maxThreadTTLHops, max(0, v)) }

func NormalizeContextRefs(in []ContextRef) []ContextRef {
	var out []ContextRef
	for _, cr := range in {
		clean := ContextRef{
			TaskName: model.SanitizeName(cr.TaskName), Slot: model.SanitizeName(cr.Slot),
			BlackboardID: strings.TrimSpace(cr.BlackboardID), Note: truncateText(cr.Note, 200),
		}
		if clean.TaskName != "" || clean.BlackboardID != "" {
			out = append(out, clean)
		}
	}
	return out
}

func SortUniqueChannelNames(in []string) []string {
	out := NormalizeSubscriptions(in)
	slices.Sort(out)
	return out
}

type BoardEntry = model.BoardEntry
type TaskRecord = model.TaskRecord
type PendingTaskDep = model.PendingTaskDep
type ContextRef = model.ContextRef

const (
	DefaultChannelContracts = "contracts"
	DefaultChannelHazards   = "hazards"
	maxThreadTTLHops        = 6
	BoardIntentFYI          = model.BoardIntentFYI
	BoardIntentContract     = model.BoardIntentContract
	BoardIntentRequestReply = model.BoardIntentRequestReply
	BoardIntentCritique     = model.BoardIntentCritique
	TaskStatusAccepted      = model.TaskStatusAccepted
	TaskStatusIncomplete    = model.TaskStatusIncomplete
	TaskStatusBlocked       = model.TaskStatusBlocked
)
