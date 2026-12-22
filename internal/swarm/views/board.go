package views

import (
	"slices"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
)

type BoardFilter struct {
	SinceSeq                                               uint64
	Author, Task, Accord, Channel, Thread, Intent, Mention string
	Kinds, Actions                                         []string
}

func (q BoardFilter) Matches(e model.BoardEntry) bool {
	if e.Seq <= q.SinceSeq {
		return false
	}
	if q.Author != "" && !strings.EqualFold(e.Author, q.Author) {
		return false
	}
	if q.Task != "" && !strings.EqualFold(e.TaskName, q.Task) {
		return false
	}
	if q.Accord != "" && !strings.EqualFold(e.AccordGateID, q.Accord) {
		return false
	}
	if q.Channel != "" && collaboration.EntryChannel(e) != q.Channel {
		return false
	}
	if q.Thread != "" && collaboration.EntryThreadID(e) != q.Thread {
		return false
	}
	if q.Intent != "" && collaboration.EntryIntent(e) != q.Intent {
		return false
	}
	if len(q.Kinds) > 0 && !slices.Contains(q.Kinds, strings.ToLower(e.Kind)) {
		return false
	}
	if len(q.Actions) > 0 && !slices.Contains(q.Actions, strings.ToLower(e.Action)) {
		return false
	}
	if q.Mention != "" {
		if !slices.Contains(e.Mentions, q.Mention) && !slices.Contains(e.Mentions, "all") {
			return false
		}
	}
	return true
}

// QueryBoard builds detached presentation values; indexed fetching stays with the repository.
func QueryBoard(all []model.BoardEntry, filter BoardFilter, mode, format string, limit int, callerName string, compactCap int) (out []model.BoardEntry, digest *model.BoardDigest, totalMatching int, lastMatchedSeq uint64) {
	if format == "digest" {
		digest = &model.BoardDigest{
			KindCounts:   make(map[string]int),
			ActionCounts: make(map[string]int),
		}
		startIdx := 0
		if filter.SinceSeq > 0 && len(all) > 0 {
			startIdx = sort.Search(len(all), func(i int) bool { return all[i].Seq > filter.SinceSeq })
		}
		for i := startIdx; i < len(all); i++ {
			e := all[i]
			if !filter.Matches(e) {
				continue
			}
			totalMatching++
			lastMatchedSeq = e.Seq
			digest.KindCounts[e.Kind]++
			actKey := e.Kind
			if e.Action != "" {
				actKey += "/" + e.Action
			}
			digest.ActionCounts[actKey]++
			if callerName != "" && e.Author != callerName &&
				(slices.Contains(e.Mentions, callerName) || slices.Contains(e.Mentions, "all")) {
				cp := model.CloneBoardEntry(e)
				cp.Text = reviewpolicy.Truncate(cp.Text, compactCap)
				digest.MentionsForMe = append(digest.MentionsForMe, cp)
			}
		}
		if len(digest.MentionsForMe) > limit {
			digest.MentionsForMe = digest.MentionsForMe[len(digest.MentionsForMe)-limit:]
		}
		out = []model.BoardEntry{}
	} else if mode == "tail" {
		for i := len(all) - 1; i >= 0; i-- {
			if filter.Matches(all[i]) {
				totalMatching++
				if len(out) < limit {
					out = append(out, model.CloneBoardEntry(all[i]))
				}
			}
		}
		slices.Reverse(out)
	} else {
		startIdx := 0
		if filter.SinceSeq > 0 && len(all) > 0 {
			startIdx = sort.Search(len(all), func(i int) bool { return all[i].Seq > filter.SinceSeq })
		}
		for i := startIdx; i < len(all); i++ {
			if filter.Matches(all[i]) {
				totalMatching++
				if len(out) < limit {
					out = append(out, model.CloneBoardEntry(all[i]))
				}
			}
		}
	}
	return
}
