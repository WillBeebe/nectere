package sqlstore

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state"
	"github.com/WillBeebe/nectere/v2/internal/swarm/state/backend"
	"github.com/WillBeebe/nexum/v3/nex"
	_ "modernc.org/sqlite"
)

func TestDigestBoardByKindActionAndMentionsQuery(t *testing.T) {
	dir := t.TempDir()
	sb, err := backend.NewSQLiteFileBackend(dir, "sqlite", "", bytes.Repeat([]byte{0x11}, 32))
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	defer func() { _ = sb.Close() }()

	st := New(sb, "swm-digest", 0, "")
	now := time.Now().UTC()
	entries := []model.BoardEntry{
		{Seq: 1, Kind: model.BoardKindChat, Action: "post", Author: "coordinator", Mentions: []string{"w1"}, Text: "hi @w1", Timestamp: now},
		{Seq: 2, Kind: model.BoardKindChat, Action: "post", Author: "w1", Mentions: []string{"w1"}, Text: "self note", Timestamp: now},
		{Seq: 3, Kind: model.BoardKindChat, Action: "post", Author: "v1", Mentions: []string{"all"}, Text: "broadcast @all", Timestamp: now},
		{Seq: 4, Kind: model.BoardKindCommitment, Action: "work_reported", Author: "w1", Text: "reported", Timestamp: now},
	}
	for _, e := range entries {
		if err := st.AppendBoard(e); err != nil {
			t.Fatalf("AppendBoard seq=%d: %v", e.Seq, err)
		}
	}

	lease, err := st.AcquireLease()
	if err != nil {
		t.Fatalf("AcquireLease: %v", err)
	}
	defer func() { _ = lease.Release() }()

	dc, err := st.DigestBoardWithLease(lease, state.BoardPageQuery{})
	if err != nil {
		t.Fatalf("DigestBoardWithLease: %v", err)
	}
	if dc.Total != 4 || dc.LatestSeq != 4 {
		t.Fatalf("unexpected digest totals: %+v", dc)
	}
	if dc.ByKindAction["chat/post"] != 3 || dc.ByKindAction["commitment/work_reported"] != 1 {
		t.Fatalf("unexpected ByKindAction: %+v", dc.ByKindAction)
	}

	mentions, err := st.QueryBoardMentionsWithLease(lease, state.BoardPageQuery{}, "w1")
	if err != nil {
		t.Fatalf("QueryBoardMentionsWithLease: %v", err)
	}
	if len(mentions) != 2 || mentions[0].Seq != 1 || mentions[1].Seq != 3 {
		t.Fatalf("expected seq 1 and 3 for w1 mentions (excluding self seq 2), got %+v", mentions)
	}
}

func TestTerminalHeaderReadCombinedQueryAndMetadata(t *testing.T) {
	dir := t.TempDir()
	sb, err := backend.NewSQLiteFileBackend(dir, "sqlite", "", bytes.Repeat([]byte{0x22}, 32))
	if err != nil {
		t.Fatalf("NewSQLiteFileBackend: %v", err)
	}
	defer func() { _ = sb.Close() }()

	now := time.Now().UTC().Truncate(time.Second)
	st := New(sb, "swm-term", 0, "")
	snap := &model.SwarmSnapshot{
		SwarmID:  "swm-term",
		Title:    "Terminal Swarm",
		Status:   model.SwarmStatusCompleted,
		Archived: true,
		Paused:   true,
		BoardSeq: 7,
		Attention: []model.AttentionEvent{
			{ID: "a1", Pending: true, Summary: "pending one"},
			{ID: "a2", Pending: false, Summary: "resolved"},
		},
		Members: map[string]*model.MemberRecord{
			"w1": {Name: "w1", ConversationID: "conv-1", Role: model.RoleWorker, State: model.MemberStateWaiting},
		},
		Tasks: map[string]*model.TaskRecord{
			"t1": {Name: "t1", Status: model.TaskStatusAccepted, Generation: 1},
			"t2": {Name: "t2", Status: model.TaskStatusRejected, Generation: 1},
		},
		Accords: map[string]*model.AccordRecord{
			"g1": {GateID: "g1", Phase: nex.AccordPhaseOpen},
			"g2": {GateID: "g2", Phase: nex.AccordPhaseDecided},
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := st.SaveSnapshot(snap); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if err := sb.CloseSwarmDB("swm-term"); err != nil {
		t.Fatal(err)
	}

	var headers TerminalHeaders
	defer headers.Close()
	dbPath := filepath.Join(dir, "swm-term", "nexum.db")
	hdr, err := headers.Read(context.Background(), dbPath, "swm-term")
	if err != nil || hdr == nil {
		t.Fatalf("TerminalHeaders.Read: hdr=%v err=%v", hdr, err)
	}
	if !hdr.Metadata.Archived || !hdr.Metadata.Paused {
		t.Fatalf("expected Archived and Paused preserved: %+v", hdr.Metadata)
	}
	if hdr.PendingAttention != 1 || len(hdr.Metadata.Attention) != 1 || !hdr.Metadata.Attention[0].Pending {
		t.Fatalf("unexpected pending attention: count=%d meta=%+v", hdr.PendingAttention, hdr.Metadata.Attention)
	}
	if hdr.Tasks != 2 || hdr.AcceptedTasks != 1 || hdr.Accords != 2 || hdr.OpenAccords != 1 {
		t.Fatalf("unexpected task/accord counts: %+v", hdr)
	}
	if len(hdr.Members) != 1 || hdr.Members[0].Name != "w1" {
		t.Fatalf("unexpected members: %+v", hdr.Members)
	}
}
