package collaboration

import (
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm/model"
	"github.com/WillBeebe/nectere/internal/swarm/reviewpolicy"
)

func truncateText(s string, n int) string { return reviewpolicy.Truncate(s, n) }

// Discussion owns ephemeral thread hop budgets and sender/recipient wake rate windows.
type Discussion struct {
	mu          sync.Mutex
	threadTTL   map[string]int
	peerWakeLog map[string][]time.Time
}

func (d *Discussion) ThreadTTL(id string) (int, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	v, ok := d.threadTTL[id]
	return v, ok
}
func (d *Discussion) ResolveThreadTTL(id string, req *int, silent bool, intent string, hydrated int, exists bool) (ttl int, record, downgrade bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.threadTTL == nil && id != "" {
		d.threadTTL = make(map[string]int)
	}
	if silent {
		if id != "" {
			d.threadTTL[id] = 0
		}
		return 0, id != "" || req != nil || intent != "", true
	}
	if id != "" {
		prev, found := d.threadTTL[id]
		if !found {
			prev, found = hydrated, exists
		}
		if found {
			ttl = max(0, prev-1)
			if req != nil {
				ttl = min(ClampTTLHops(*req), ttl)
			}
		} else if req != nil {
			ttl = ClampTTLHops(*req)
		} else {
			ttl = 2
		}
		d.threadTTL[id] = ttl
		return ttl, true, ttl == 0
	}
	if req != nil {
		ttl = ClampTTLHops(*req)
		return ttl, true, ttl == 0
	}
	return 2, intent != "", false
}
func (d *Discussion) AllowPeerWake(sender, recipient string, now time.Time, capCount int, window time.Duration) bool {
	if sender == model.RoleCoordinator || sender == "" || recipient == "" {
		return true
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.peerWakeLog == nil {
		d.peerWakeLog = make(map[string][]time.Time)
	}
	key, cutoff := sender+"->"+recipient, now.Add(-window)
	kept := slices.DeleteFunc(d.peerWakeLog[key], func(ts time.Time) bool { return !ts.After(cutoff) })
	if len(kept) >= capCount {
		d.peerWakeLog[key] = kept
		return false
	}
	d.peerWakeLog[key] = append(kept, now)
	return true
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

	for _, mem := range st.Members {
		if mem != nil && mem.State != model.MemberStateKilled && EntryRelevant(st, mem, e, gateVoters) && e.Seq > mem.RelevantBoardSeq {
			mem.RelevantBoardSeq = e.Seq
			changed = append(changed, mem.Name)

		}
	}
	return
}
