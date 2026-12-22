package state

import (
	"cmp"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"slices"
	"strconv"
	"strings"
)

func NormalizeLowerTokens(vals []string) []string {
	var out []string
	for _, v := range vals {
		if c := strings.ToLower(strings.TrimSpace(v)); c != "" {
			out = append(out, c)
		}
	}
	return out
}

func FilterBoardEntries(all []model.BoardEntry, q BoardPageQuery) []model.BoardEntry {
	taskF, kindF, actionF := strings.TrimSpace(q.TaskName), strings.ToLower(strings.TrimSpace(q.Kind)), strings.ToLower(strings.TrimSpace(q.Action))
	kindsF, actionsF := NormalizeLowerTokens(q.Kinds), NormalizeLowerTokens(q.Actions)
	chF, thF, intentF := strings.TrimSpace(q.Channel), strings.TrimSpace(q.ThreadID), strings.ToLower(strings.TrimSpace(q.Intent))
	accordF, authorF := strings.TrimSpace(q.AccordGateID), strings.TrimSpace(q.Author)
	var out []model.BoardEntry
	tail := q.Tail && q.SinceSeq == 0 && q.Limit > 0
	for i := range all {
		e := all[i]
		if tail {
			e = all[len(all)-1-i]
		}
		if (q.SinceSeq > 0 && e.Seq <= q.SinceSeq) || (taskF != "" && !strings.EqualFold(e.TaskName, taskF)) ||
			(kindF != "" && !strings.EqualFold(e.Kind, kindF)) || (len(kindsF) > 0 && !slices.Contains(kindsF, strings.ToLower(e.Kind))) ||
			(actionF != "" && !strings.EqualFold(e.Action, actionF)) || (len(actionsF) > 0 && !slices.Contains(actionsF, strings.ToLower(e.Action))) ||
			(accordF != "" && !strings.EqualFold(e.AccordGateID, accordF)) || (authorF != "" && !strings.EqualFold(e.Author, authorF)) {
			continue
		}
		if chF != "" || thF != "" || intentF != "" {
			ch, th, intent, _ := BoardEntryRoutingCols(e)
			if (chF != "" && ch != chF) || (thF != "" && th != thF) || (intentF != "" && strings.ToLower(intent) != intentF) {
				continue
			}
		}
		out = append(out, e)
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	if tail {
		slices.Reverse(out)
	}
	return out
}

func BoardEntryRoutingCols(e model.BoardEntry) (channel, threadID, intent string, ttlHops int) {
	channel, threadID, intent, ttlHops = strings.TrimSpace(e.Channel), strings.TrimSpace(e.ThreadID), strings.TrimSpace(e.Intent), e.TTLHops
	if len(e.Meta) > 0 {
		channel, threadID, intent = cmp.Or(channel, strings.TrimSpace(e.Meta["channel"])), cmp.Or(threadID, strings.TrimSpace(e.Meta["thread_id"])), cmp.Or(intent, strings.TrimSpace(e.Meta["intent"]))
		if ttlHops == 0 {
			if parsed, err := strconv.Atoi(strings.TrimSpace(e.Meta["ttl_hops"])); err == nil {
				ttlHops = parsed
			}
		}
	}
	return channel, threadID, intent, ttlHops
}

func NormalizeLoadedSnapshot(st *model.SwarmSnapshot) {
	if st.Members == nil {
		st.Members = make(map[string]*model.MemberRecord)
	}
	if st.Tasks == nil {
		st.Tasks = make(map[string]*model.TaskRecord)
	}
	if st.Accords == nil {
		st.Accords = make(map[string]*model.AccordRecord)
	}
}
