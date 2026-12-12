package collaboration

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/internal/swarm/model"
)

func NormalizeChannelName(raw string) string {
	s := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(raw)), "#")
	if s == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == ':' || r == '.' || r == '/' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-:/")
	if len(out) > 96 {
		return out[:96]
	}
	return out
}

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

func EntryChannel(e BoardEntry) string {
	return EntryMetaField(e.Channel, "channel", e.Meta, NormalizeChannelName)
}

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

func IsSilentEntry(e BoardEntry) bool { return e.Meta != nil && e.Meta["silent"] == "true" }

func DefaultMemberSubscriptions(extra ...string) []string {
	return NormalizeSubscriptions(append([]string{DefaultChannelContracts, DefaultChannelHazards}, extra...))
}

func NormalizeSubscriptions(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	var out []string
	seen := make(map[string]struct{}, len(in))
	for _, s := range in {
		if norm := NormalizeChannelName(s); norm != "" {
			if _, dup := seen[norm]; !dup {
				seen[norm] = struct{}{}
				out = append(out, norm)
			}
		}
	}
	return out
}

func IsTerminalTaskStatus(status string) bool {
	return status == TaskStatusAccepted || status == TaskStatusIncomplete || status == TaskStatusBlocked
}

func TaskRefsName(t *TaskRecord, target string) bool {
	return slices.ContainsFunc(t.PendingDeps, func(d PendingTaskDep) bool { return d.TaskName == target }) ||
		slices.ContainsFunc(t.ContextRefs, func(c ContextRef) bool { return c.TaskName == target })
}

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
