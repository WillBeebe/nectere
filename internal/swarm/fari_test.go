package swarm

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nectere/internal/scriptum/link"
)

func setupFariTestSwarm(t *testing.T, names ...string) (*Manager, string, map[string]string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(mgr.Close)
	coordConv := "conv-coord-fari"
	snap, err := mgr.InitSwarm(ctx, InitSwarmRequest{
		Title:             "Fari v1 test",
		GoalPurpose:       "Verify Fari v1 limits and swarm caps",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatalf("InitSwarm: %v", err)
	}
	convs := map[string]string{"coordinator": coordConv}
	for _, name := range names {
		rec, err := mgr.SpawnMember(ctx, SpawnMemberRequest{
			SwarmID:      snap.SwarmID,
			CallerConvID: coordConv,
			Name:         name,
			Role:         RoleWorker,
			Brief:        "worker " + name,
		})
		if err != nil {
			t.Fatalf("SpawnMember(%s): %v", name, err)
		}
		convs[name] = rec.ConversationID
	}
	return mgr, snap.SwarmID, convs
}

func TestFariV1FrameAndStreamLimits(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	if MaxFariThreads != 2048 || MaxFariFrames != 65536 || DefaultFariReadLimit != 256 || MaxFariReadLimit != 1024 {
		t.Fatalf("unexpected Fari caps: threads=%d frames=%d defaultRead=%d maxRead=%d",
			MaxFariThreads, MaxFariFrames, DefaultFariReadLimit, MaxFariReadLimit)
	}
	ctx := context.Background()
	mgr, sid, convs := setupFariTestSwarm(t, "one", "two")

	// Reject 4,097 tokens and 4,097+ UTF-8 bytes before opening a conversation.
	if _, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
		Action: "send", Peer: "two", Kind: "say", Tokens: make([]uint16, fari.MaxTokensV1+1),
	}); err == nil || !strings.Contains(err.Error(), "4096") {
		t.Fatalf("expected 4096-token rejection, got %v", err)
	}
	if _, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
		Action: "send", Peer: "two", Kind: "say", Text: strings.Repeat("a", fari.MaxTokensV1+1),
	}); err == nil || !strings.Contains(err.Error(), "4096") {
		t.Fatalf("expected 4096-byte text rejection, got %v", err)
	}
	if _, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
		Action: "send", Peer: "two", Kind: "say", Text: strings.Repeat("Δ", fari.MaxTokensV1/2+1),
	}); err == nil || !strings.Contains(err.Error(), "4096") {
		t.Fatalf("expected multibyte 4098-byte text rejection, got %v", err)
	}

	// Accept exactly 4,096 max-uint16 tokens and 4,096 UTF-8 bytes (2,048 two-byte runes).
	full := slices.Repeat([]uint16{65535}, fari.MaxTokensV1)
	res, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
		Action: "send", Peer: "two", Kind: "say", Tokens: full,
	})
	if err != nil || len(res.Frames) != 1 || len(res.Frames[0].Tokens) != fari.MaxTokensV1 {
		t.Fatalf("4096-token send failed: %v", err)
	}
	text4096 := strings.Repeat("Δ", fari.MaxTokensV1/2)
	resText, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{
		Action: "send", Peer: "one", Kind: "say", Text: text4096,
	})
	if err != nil || resText.Frames[0].Text != text4096 {
		t.Fatalf("4096-byte UTF-8 send failed: %v", err)
	}

	// Confirm the underlying conversation uses fari/stream/v1.
	ls, _, err := mgr.resolveSwarmAndMember(sid, convs["one"])
	if err != nil {
		t.Fatal(err)
	}
	ls.mu.Lock()
	for _, c := range ls.fari {
		if c.stream[0].Protocol() != fari.ProtocolV1 || c.stream[1].Protocol() != fari.ProtocolV1 {
			ls.mu.Unlock()
			t.Fatalf("expected %s, got %s/%s", fari.ProtocolV1, c.stream[0].Protocol(), c.stream[1].Protocol())
		}
	}
	ls.mu.Unlock()

	// Accept 65,536-token multipart stream (16 x 4,096 part + empty end); reject 65,537.
	var tail string
	for range fari.MaxStreamTokensV1 / fari.MaxTokensV1 {
		r, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
			Action: "send", Peer: "two", Kind: "part", Tokens: full, ReplyTo: tail,
		})
		if err != nil {
			t.Fatalf("multipart part failed: %v", err)
		}
		tail = r.Frames[0].ID
	}
	if _, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
		Action: "send", Peer: "two", Kind: "end", Tokens: []uint16{1}, ReplyTo: tail,
	}); err == nil {
		t.Fatal("expected 65537-token stream rejection")
	}
	done, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
		Action: "send", Peer: "two", Kind: "end", ReplyTo: tail,
	})
	if err != nil || len(done.Frames[0].Tokens) != fari.MaxStreamTokensV1 {
		t.Fatalf("65536-token end failed: %v", err)
	}
}

func TestFariThreadCapBoundary(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	ctx := context.Background()
	mgr, sid, convs := setupFariTestSwarm(t, "one", "two", "three")
	ls, _, err := mgr.resolveSwarmAndMember(sid, convs["one"])
	if err != nil {
		t.Fatal(err)
	}
	ls.mu.Lock()
	ls.fari = make(map[fariScope]*conversation, MaxFariThreads)
	for i := range MaxFariThreads - 1 {
		scope := fariScope{Writers: [2]string{"a", fmt.Sprintf("peer-%04d", i)}}
		ls.fari[scope] = &conversation{wire: &link.Mesh{}}
	}
	ls.mu.Unlock()

	// 2,048th thread succeeds.
	if _, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
		Action: "send", Peer: "two", Kind: "say", Text: "thread 2048",
	}); err != nil {
		t.Fatalf("thread %d rejected: %v", MaxFariThreads, err)
	}
	// 2,049th thread is rejected.
	if _, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
		Action: "send", Peer: "three", Kind: "say", Text: "thread 2049",
	}); err == nil || !strings.Contains(err.Error(), "2048") {
		t.Fatalf("expected thread cap error at %d, got %v", MaxFariThreads+1, err)
	}
	// Appending to an existing thread still succeeds while total frames < MaxFariFrames.
	if _, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
		Action: "send", Peer: "two", Kind: "say", Text: "still allowed",
	}); err != nil {
		t.Fatalf("existing thread rejected at thread cap: %v", err)
	}
}

func TestFariFrameCapBoundary(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	ctx := context.Background()
	mgr, sid, convs := setupFariTestSwarm(t, "one", "two", "three")
	ls, _, err := mgr.resolveSwarmAndMember(sid, convs["one"])
	if err != nil {
		t.Fatal(err)
	}
	ls.mu.Lock()
	ls.fari = map[fariScope]*conversation{
		{Writers: [2]string{"a", "b"}}: {wire: &link.Mesh{}, ids: make([]string, MaxFariFrames-2)},
	}
	ls.mu.Unlock()

	// Frames 65,535 and 65,536 succeed.
	for i := range 2 {
		if _, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
			Action: "send", Peer: "two", Kind: "say", Tokens: []uint16{uint16(i + 1)},
		}); err != nil {
			t.Fatalf("frame %d rejected: %v", MaxFariFrames-1+i, err)
		}
	}
	// Frame 65,537 is rejected on both existing and new threads.
	for _, peer := range []string{"two", "three"} {
		if _, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
			Action: "send", Peer: peer, Kind: "say", Tokens: []uint16{9},
		}); err == nil || !strings.Contains(err.Error(), "65536") {
			t.Fatalf("expected frame cap error for peer %s, got %v", peer, err)
		}
	}
}

func TestFariReadPageBoundaries(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	ctx := context.Background()
	mgr, sid, convs := setupFariTestSwarm(t, "one", "two")
	total := MaxFariReadLimit + 1
	for i := range total {
		if _, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{
			Action: "send", Peer: "two", Kind: "say", Tokens: []uint16{uint16(i)},
		}); err != nil {
			t.Fatalf("send %d: %v", i+1, err)
		}
	}
	// Default page size is 256.
	def, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{Action: "read", Peer: "one"})
	if err != nil || len(def.Frames) != DefaultFariReadLimit || def.Count != total {
		t.Fatalf("default read: len=%d count=%d err=%v (want len=%d count=%d)",
			len(def.Frames), def.Count, err, DefaultFariReadLimit, total)
	}
	// Maximum page size is 1,024.
	full, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{Action: "read", Peer: "one", Limit: MaxFariReadLimit})
	if err != nil || len(full.Frames) != MaxFariReadLimit || full.Frames[MaxFariReadLimit-1].Seq != MaxFariReadLimit {
		t.Fatalf("max read: len=%d err=%v", len(full.Frames), err)
	}
	// Remaining frame 1,025 via after_seq.
	tail, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{Action: "read", Peer: "one", AfterSeq: MaxFariReadLimit})
	if err != nil || len(tail.Frames) != 1 || tail.Frames[0].Seq != total {
		t.Fatalf("tail read: len=%d err=%v", len(tail.Frames), err)
	}
	// 1,025 and negative values rejected.
	if _, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{
		Action: "read", Peer: "one", Limit: MaxFariReadLimit + 1,
	}); err == nil || !strings.Contains(err.Error(), "1024") {
		t.Fatalf("expected limit > 1024 rejection, got %v", err)
	}
	if _, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{
		Action: "read", Peer: "one", Limit: -1,
	}); err == nil {
		t.Fatal("expected negative limit rejection")
	}
	if _, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{
		Action: "read", Peer: "one", AfterSeq: -1,
	}); err == nil {
		t.Fatal("expected negative after_seq rejection")
	}
}
