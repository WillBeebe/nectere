// Package boardpolicy computes channel subscriptions and board relevance from domain records.
package boardpolicy

import (
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"slices"
	"strings"
)

const (
	DefaultChannelContracts = "contracts"
	DefaultChannelHazards   = "hazards"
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

func EntryChannel(e model.BoardEntry) string {
	if ch := NormalizeChannelName(e.Channel); ch != "" {
		return ch
	}
	return NormalizeChannelName(e.Meta["channel"])
}

func IsSilentEntry(e model.BoardEntry) bool { return e.Meta != nil && e.Meta["silent"] == "true" }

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
	in := DefaultDecideChannelTerminalStatusInput()
	if len(status) <= 2048 {
		validASCII := true
		for i := 0; i < len(status); i++ {
			if status[i] < 0x20 || status[i] > 0x7E {
				validASCII = false
				break
			}
		}
		if validASCII {
			in.Status = status
		} else {
			in.Status = "__invalid__"
		}
	} else {
		in.Status = "__invalid__"
	}
	res, err := DecideChannelTerminalStatus(in)
	return err == nil && res == "yes"
}

func TaskRefsName(t *model.TaskRecord, target string) bool {
	return slices.ContainsFunc(t.PendingDeps, func(d model.PendingTaskDep) bool { return d.TaskName == target }) ||
		slices.ContainsFunc(t.ContextRefs, func(c model.ContextRef) bool { return c.TaskName == target })
}
func MemberSubscribed(mem *model.MemberRecord, ch string) bool {
	if mem == nil {
		return false
	}
	ch = NormalizeChannelName(ch)
	return ch != "" && (ch == DefaultChannelContracts || ch == DefaultChannelHazards || slices.ContainsFunc(mem.Subscriptions, func(s string) bool { return NormalizeChannelName(s) == ch }))
}

// AddSubscriptions applies a command while the caller holds the aggregate lock.
func AddSubscriptions(mem *model.MemberRecord, channels ...string) bool {
	if mem == nil {
		return false
	}
	norm := NormalizeSubscriptions(append(append([]string{DefaultChannelContracts, DefaultChannelHazards}, mem.Subscriptions...), channels...))
	if slices.Equal(mem.Subscriptions, norm) {
		return false
	}
	mem.Subscriptions = norm
	return true
}

func SyncTaskSubscriptions(st *model.SwarmSnapshot, rec *model.TaskRecord, assignee string, witnesses []string) (changed []string) {
	if rec == nil || st == nil {
		return
	}
	taskCh, witnessCh := "task:"+rec.Name, "witness:"+rec.Name
	if am := st.Members[assignee]; am != nil && am.State != model.MemberStateKilled {
		chs := []string{taskCh}
		for _, dep := range rec.PendingDeps {
			if dep.TaskName != "" {
				chs = append(chs, "task:"+dep.TaskName)
			}
		}
		for _, cr := range rec.ContextRefs {
			if cr.TaskName != "" {
				chs = append(chs, "task:"+cr.TaskName)
			}
		}
		if AddSubscriptions(am, chs...) {
			changed = append(changed, am.Name)
		}
	}
	for _, wn := range witnesses {
		if wm := st.Members[wn]; wm != nil && wm.State != model.MemberStateKilled {
			if AddSubscriptions(wm, taskCh, witnessCh) {
				changed = append(changed, wm.Name)
			}
		}
	}

	return
}
func PruneTaskSubscriptions(st *model.SwarmSnapshot, taskName string) (changed []string) {
	if st == nil || taskName == "" {
		return
	}
	taskCh, witnessCh := "task:"+taskName, "witness:"+taskName
	stillTask, stillWit := make(map[string]bool), make(map[string]bool)
	for _, t := range st.Tasks {
		if t == nil || IsTerminalTaskStatus(t.Status) {
			continue
		}
		if t.Name == taskName {
			if t.Assignee != "" {
				stillTask[t.Assignee] = true
			}
			for _, wn := range t.RequiredWitnesses {
				stillTask[wn], stillWit[wn] = true, true
			}
		} else if TaskRefsName(t, taskName) && t.Assignee != "" {
			stillTask[t.Assignee] = true
		}
	}
	for _, mem := range st.Members {
		if mem == nil || len(mem.Subscriptions) == 0 {
			continue
		}
		kept := slices.DeleteFunc(slices.Clone(mem.Subscriptions), func(sub string) bool {
			norm := NormalizeChannelName(sub)
			return (norm == taskCh && !stillTask[mem.Name]) || (norm == witnessCh && !stillWit[mem.Name])
		})
		if len(kept) != len(mem.Subscriptions) {
			mem.Subscriptions = kept
			changed = append(changed, mem.Name)
		}
	}

	return
}
func EntryRelevant(st *model.SwarmSnapshot, mem *model.MemberRecord, e model.BoardEntry, gateVoters []string) bool {
	if mem == nil || mem.State == model.MemberStateKilled || e.Author == mem.Name {
		return false
	}
	ch := EntryChannel(e)
	if IsSilentEntry(e) {
		return ch != "" && MemberSubscribed(mem, ch)
	}
	if mem.Name == model.RoleCoordinator || slices.Contains(e.Mentions, mem.Name) || slices.Contains(e.Mentions, "all") ||
		(ch != "" && MemberSubscribed(mem, ch)) {
		return true
	}
	if e.TaskName != "" {
		if t := st.Tasks[e.TaskName]; t != nil && (t.Assignee == mem.Name || slices.Contains(t.RequiredWitnesses, mem.Name)) {
			return true
		}
		for _, t := range st.Tasks {
			if t != nil && !IsTerminalTaskStatus(t.Status) &&
				(t.Assignee == mem.Name || slices.Contains(t.RequiredWitnesses, mem.Name)) && TaskRefsName(t, e.TaskName) {
				return true
			}
		}
	}
	return e.AccordGateID != "" && slices.Contains(gateVoters, mem.Name)
}
func AdvanceRelevantBoardSeq(st *model.SwarmSnapshot, e model.BoardEntry, gateVoters []string) (changed []string) {
	if st == nil || e.Seq == 0 {
		return
	}
	ch := EntryChannel(e)
	silent := IsSilentEntry(e)
	if silent && ch == "" {
		return
	}
	var mentionAll bool
	var relevant map[string]struct{}
	addRelevant := func(name string) {
		if name == "" {
			return
		}
		if relevant == nil {
			relevant = make(map[string]struct{}, 8)
		}
		relevant[name] = struct{}{}
	}
	if !silent {
		addRelevant(model.RoleCoordinator)
		for _, mn := range e.Mentions {
			if mn == "all" {
				mentionAll = true
				break
			}
			addRelevant(mn)
		}
		if !mentionAll && e.TaskName != "" {
			for _, t := range st.Tasks {
				if t == nil {
					continue
				}
				if t.Name == e.TaskName || (!IsTerminalTaskStatus(t.Status) && TaskRefsName(t, e.TaskName)) {
					addRelevant(t.Assignee)
					for _, wn := range t.RequiredWitnesses {
						addRelevant(wn)
					}
				}
			}
		}
		if !mentionAll && e.AccordGateID != "" {
			for _, v := range gateVoters {
				addRelevant(v)
			}
		}
	}
	for _, mem := range st.Members {
		if mem == nil || mem.State == model.MemberStateKilled || e.Author == mem.Name || e.Seq <= mem.RelevantBoardSeq {
			continue
		}
		hit := false
		if silent {
			hit = MemberSubscribed(mem, ch)
		} else if mentionAll {
			hit = true
		} else {
			if _, ok := relevant[mem.Name]; ok {
				hit = true
			} else if ch != "" && MemberSubscribed(mem, ch) {
				hit = true
			}
		}
		if hit {
			mem.RelevantBoardSeq = e.Seq
			changed = append(changed, mem.Name)
		}
	}
	return
}
