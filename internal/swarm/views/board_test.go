package views

import (
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/swarm/collaboration"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

func TestFilteredBoardPaginationAndCursorPreserveUnseenWake(t *testing.T) {
	entries := []model.BoardEntry{
		{Seq: 1, Kind: "discussion", TaskName: "one"},
		{Seq: 2, Kind: "discussion", TaskName: "two"},
		{Seq: 3, Kind: "discussion", TaskName: "one", Author: "worker", Mentions: []string{"reviewer"}},
		{Seq: 4, Kind: "discussion", TaskName: "two"},
		{Seq: 5, Kind: "discussion", TaskName: "one", Author: "worker", Mentions: []string{"all"}},
	}
	filter := BoardFilter{SinceSeq: 1, Task: "one"}
	page, _, total, _ := QueryBoard(entries, filter, "forward", "full", 1, "reviewer", 100)
	if total != 2 || len(page) != 1 || page[0].Seq != 3 {
		t.Fatalf("filtered first page = %+v, total=%d", page, total)
	}
	member := &model.MemberRecord{LastReadSeq: 1, PendingWakeSeq: 5}
	_, cleared := collaboration.AdvanceReadCursor(member, page[0].Seq)
	if cleared || member.PendingWakeSeq != 5 || member.LastReadSeq != 3 {
		t.Fatal("reading a limited page cleared a wake for an unseen entry")
	}
	page[0].Mentions[0] = "mutated"
	filter.SinceSeq = member.LastReadSeq
	page, _, total, _ = QueryBoard(entries, filter, "forward", "full", 1, "reviewer", 100)
	if total != 1 || len(page) != 1 || page[0].Seq != 5 {
		t.Fatalf("filtered second page = %+v, total=%d", page, total)
	}
	_, cleared = collaboration.AdvanceReadCursor(member, page[0].Seq)
	if !cleared || member.PendingWakeSeq != 0 {
		t.Fatal("reading the wake entry did not clear its pending wake")
	}
	_, digest, total, last := QueryBoard(entries, BoardFilter{SinceSeq: 1, Task: "one"}, "forward", "digest", 1, "reviewer", 100)
	if total != 2 || last != 5 || digest.KindCounts["discussion"] != 2 || len(digest.MentionsForMe) != 1 || digest.MentionsForMe[0].Seq != 5 {
		t.Fatalf("digest lost filtered coverage or its bounded mention tail: %+v, total=%d, last=%d", digest, total, last)
	}
	digest.MentionsForMe[0].Mentions[0] = "mutated"
	if entries[2].Mentions[0] != "reviewer" || entries[4].Mentions[0] != "all" {
		t.Fatal("query results alias persisted board entries")
	}
}
