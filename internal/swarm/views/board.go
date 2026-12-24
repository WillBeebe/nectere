package views

import (
	"slices"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/reviewpolicy"
	"github.com/WillBeebe/nectere/v2/internal/swarm/views/internal/viewsw5"
)

type BoardFilter struct {
	SinceSeq                                               uint64
	Author, Task, Accord, Channel, Thread, Intent, Mention string
	Kinds, Actions                                         []string
}

func isASCIIBytes(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func canF5Str(s string, maxBytes int) bool {
	return len(s) <= maxBytes && utf8.ValidString(s)
}

func canF5ASCIIStr(s string, maxBytes int) bool {
	return len(s) <= maxBytes && isASCIIBytes(s)
}

func allF5Strs(xs []string, maxBytes int) bool {
	for _, s := range xs {
		if !canF5Str(s, maxBytes) {
			return false
		}
	}
	return true
}

func canUseF5BoardMatch(q BoardFilter, e model.BoardEntry, ch, th, in string) bool {
	if len(q.Kinds) > 64 || len(q.Actions) > 64 || len(e.Mentions) > 128 {
		return false
	}
	if !canF5ASCIIStr(q.Author, 256) || !canF5ASCIIStr(q.Task, 256) || !canF5ASCIIStr(q.Accord, 256) {
		return false
	}
	if q.Author != "" && !canF5ASCIIStr(e.Author, 256) {
		return false
	}
	if q.Task != "" && !canF5ASCIIStr(e.TaskName, 256) {
		return false
	}
	if q.Accord != "" && !canF5ASCIIStr(e.AccordGateID, 256) {
		return false
	}
	if !canF5Str(e.Author, 256) || !canF5Str(e.TaskName, 256) || !canF5Str(e.AccordGateID, 256) {
		return false
	}
	if !canF5Str(q.Channel, 256) || !canF5Str(ch, 256) || !canF5Str(q.Thread, 256) || !canF5Str(th, 256) || !canF5Str(q.Intent, 256) || !canF5Str(in, 256) {
		return false
	}
	if len(q.Kinds) > 0 && (!canF5ASCIIStr(e.Kind, 128) || !allF5Strs(q.Kinds, 128)) {
		return false
	}
	if len(q.Actions) > 0 && (!canF5ASCIIStr(e.Action, 128) || !allF5Strs(q.Actions, 128)) {
		return false
	}
	if !canF5Str(e.Kind, 128) || !canF5Str(e.Action, 128) || !canF5Str(q.Mention, 256) || !allF5Strs(e.Mentions, 256) {
		return false
	}
	return true
}

func (q BoardFilter) Matches(e model.BoardEntry) bool {
	ch := collaboration.EntryChannel(e)
	th := collaboration.EntryThreadID(e)
	intent := collaboration.EntryIntent(e)
	if canUseF5BoardMatch(q, e, ch, th, intent) {
		matched, err := viewsw5.TryBoardEntryMatches(
			viewsw5.BoardFilterIn{
				SinceSeq: q.SinceSeq,
				Author:   q.Author,
				Task:     q.Task,
				Accord:   q.Accord,
				Channel:  q.Channel,
				Thread:   q.Thread,
				Intent:   q.Intent,
				Mention:  q.Mention,
				Kinds:    q.Kinds,
				Actions:  q.Actions,
			},
			viewsw5.BoardEntryMatchIn{
				Seq:          e.Seq,
				Author:       e.Author,
				TaskName:     e.TaskName,
				AccordGateId: e.AccordGateID,
				Channel:      ch,
				ThreadId:     th,
				Intent:       intent,
				Kind:         e.Kind,
				Action:       e.Action,
				Mentions:     e.Mentions,
			},
		)
		if err == nil {
			return matched
		}
	}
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
	if q.Channel != "" && ch != q.Channel {
		return false
	}
	if q.Thread != "" && th != q.Thread {
		return false
	}
	if q.Intent != "" && intent != q.Intent {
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

func boardActionKey(kind, action string) string {
	if canF5Str(kind, 128) && canF5Str(action, 128) {
		out, err := viewsw5.TryBoardActionKey(kind, action)
		if err == nil && out.Ok {
			return out.Key
		}
	}
	if action != "" {
		return kind + "/" + action
	}
	return kind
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
			digest.ActionCounts[boardActionKey(e.Kind, e.Action)]++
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
		var matchedIdx []int64
		for i := range all {
			if filter.Matches(all[i]) {
				matchedIdx = append(matchedIdx, int64(i))
			}
		}
		totalMatching = len(matchedIdx)
		if len(matchedIdx) <= 512 {
			win, err := viewsw5.TrySelectBoardWindow(matchedIdx, "tail", int64(limit))
			if err == nil {
				for _, idx := range win {
					out = append(out, model.CloneBoardEntry(all[idx]))
				}
				return
			}
		}
		for i := len(matchedIdx) - 1; i >= 0 && len(out) < limit; i-- {
			out = append(out, model.CloneBoardEntry(all[matchedIdx[i]]))
		}
		slices.Reverse(out)
	} else {
		startIdx := 0
		if filter.SinceSeq > 0 && len(all) > 0 {
			startIdx = sort.Search(len(all), func(i int) bool { return all[i].Seq > filter.SinceSeq })
		}
		var matchedIdx []int64
		for i := startIdx; i < len(all); i++ {
			if filter.Matches(all[i]) {
				matchedIdx = append(matchedIdx, int64(i))
			}
		}
		totalMatching = len(matchedIdx)
		if len(matchedIdx) <= 512 {
			win, err := viewsw5.TrySelectBoardWindow(matchedIdx, "forward", int64(limit))
			if err == nil {
				for _, idx := range win {
					out = append(out, model.CloneBoardEntry(all[idx]))
				}
				return
			}
		}
		for i := 0; i < len(matchedIdx) && len(out) < limit; i++ {
			out = append(out, model.CloneBoardEntry(all[matchedIdx[i]]))
		}
	}
	return
}
