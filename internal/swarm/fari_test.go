package swarm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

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
	if err != nil || len(def.Frames) != DefaultFariReadLimit || def.Count != total || def.NextAfterSeq != DefaultFariReadLimit {
		t.Fatalf("default read: len=%d count=%d err=%v (want len=%d count=%d)",
			len(def.Frames), def.Count, err, DefaultFariReadLimit, total)
	}
	// Maximum page size is 1,024.
	full, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{Action: "read", Peer: "one", Limit: MaxFariReadLimit})
	if err != nil || len(full.Frames) != MaxFariReadLimit || full.Frames[MaxFariReadLimit-1].Seq != MaxFariReadLimit || full.NextAfterSeq != MaxFariReadLimit {
		t.Fatalf("max read: len=%d err=%v", len(full.Frames), err)
	}
	// Remaining frame 1,025 via after_seq.
	tail, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{Action: "read", Peer: "one", AfterSeq: full.NextAfterSeq})
	if err != nil || len(tail.Frames) != 1 || tail.Frames[0].Seq != total || tail.NextAfterSeq != 0 {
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

// Pause the caller in Future.Await after submission, independently of the
// worker's context. This forces the caller and worker to resume in either order.
type fariAwaitContext struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
	resume  chan struct{}
}

func (c *fariAwaitContext) Done() <-chan struct{} {
	c.once.Do(func() {
		close(c.waiting)
		if c.resume != nil {
			select {
			case <-c.resume:
			case <-c.Context.Done():
			}
		}
	})
	return c.Context.Done()
}

func TestFariPublishBeforeAcknowledgment(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	mgr, sid, convs := setupFariTestSwarm(t, "one", "two")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// ScheduleEvent may synchronously read the thread. A callback should
	// observe the new turn without waiting on any lock held by its sender.
	wakes := make(chan int, 2)
	mgr.waker.SetExternalWakeCallback(func(w wakeRequest) bool {
		if w.memberName == "two" && strings.Contains(w.reason, "Fari") {
			read, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{Action: "read", Peer: "one"})
			if err != nil {
				t.Errorf("read during wake: %v", err)
			} else {
				wakes <- read.Count
			}
		}
		return true
	})
	first := &fariAwaitContext{Context: ctx, waiting: make(chan struct{}), resume: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, err := mgr.Fari(first, sid, convs["one"], FariRequest{Action: "send", Peer: "two", Kind: "say", Text: "first"})
		done <- err
	}()
	select {
	case <-first.waiting:
	case err := <-done:
		t.Fatalf("first caller returned before waiting: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second, err := mgr.Fari(ctx, sid, convs["one"], FariRequest{Action: "send", Peer: "two", Kind: "say", Text: "second"})
	if err != nil {
		t.Fatal(err)
	}
	read, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{Action: "read", Peer: "one"})
	if err != nil {
		t.Fatal(err)
	}
	if second.Count != 2 || read.Root != second.Root || len(read.Frames) != 2 ||
		read.Frames[0].Text != "first" || read.Frames[1].Text != "second" {
		t.Fatalf("acknowledged %d frames but peer saw %d", second.Count, len(read.Frames))
	}
	if len(wakes) != 2 || <-wakes != 1 || <-wakes != 2 {
		t.Fatal("recipient did not see each committed prefix at wake time")
	}
	close(first.resume)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestFariPreservesHistoryOnPoolRejectionAndWithdrawal(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	mgr, sid, convs := setupFariTestSwarm(t, "one", "two", "three")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	pool, err := fari.NewPool(ctx, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	mgr.fariPool = pool
	send := FariRequest{Action: "send", Peer: "two", Kind: "say", Text: "first"}
	first, err := mgr.Fari(ctx, sid, convs["one"], send)
	if err != nil {
		t.Fatal(err)
	}
	// Hold the worker, then fill both queue slots with a cancellable send
	// and a barrier that lets us verify the withdrawn send never ran.
	started, release := make(chan struct{}), make(chan struct{})
	_, err = pool.Submit(func(ctx context.Context) error {
		close(started)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	queued, withdraw := context.WithCancel(ctx)
	defer withdraw()
	pending := &fariAwaitContext{Context: queued, waiting: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		_, err := mgr.Fari(pending, sid, convs["one"], send)
		done <- err
	}()
	select {
	case <-pending.waiting:
	case err := <-done:
		t.Fatalf("send returned before entering the queue: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	barrier, err := pool.Submit(func(context.Context) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	for _, peer := range []string{"two", "three"} {
		req := send
		req.Peer = peer
		if _, err := mgr.Fari(ctx, sid, convs["one"], req); !errors.Is(err, fari.ErrPoolFull) {
			t.Fatalf("send to %s: expected queue full, got %v", peer, err)
		}
	}
	withdraw()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("withdrawal: %v", err)
	}
	ls, _, err := mgr.resolveSwarmAndMember(sid, convs["one"])
	if err != nil {
		t.Fatal(err)
	}
	ls.mu.Lock()
	threads, reserved := len(ls.fari), ls.fariReserved
	for _, c := range ls.fari {
		reserved += c.inFlight
	}
	ls.mu.Unlock()
	if threads != 1 || reserved != 0 {
		t.Fatalf("after withdrawal: threads=%d outstanding reservations=%d", threads, reserved)
	}
	close(release)
	if err := barrier.Await(ctx); err != nil {
		t.Fatal(err)
	}
	read, err := mgr.Fari(ctx, sid, convs["two"], FariRequest{Action: "read", Peer: "one"})
	if err != nil || read.Count != 1 || read.Root != first.Root {
		t.Fatalf("lost or changed verified history: %+v, err=%v", read, err)
	}
	send.Text = "second"
	second, err := mgr.Fari(ctx, sid, convs["one"], send)
	if err != nil || second.Count != 2 {
		t.Fatalf("could not continue existing call: %+v, err=%v", second, err)
	}
}

func TestFariUncertainDeliveryRetiresCall(t *testing.T) {
	if !link.Available {
		t.Skip("Fari delivery needs the in-memory Comlink handset")
	}
	mgr, sid, convs := setupFariTestSwarm(t, "one", "two")
	send := FariRequest{Action: "send", Peer: "two", Kind: "say", Text: "one"}
	first, err := mgr.Fari(t.Context(), sid, convs["one"], send)
	if err != nil {
		t.Fatal(err)
	}
	ls, _, err := mgr.resolveSwarmAndMember(sid, convs["one"])
	if err != nil {
		t.Fatal(err)
	}
	// Break only the handset. Signing will advance the sender's replica
	// before transport fails, so this call cannot be reused safely.
	ls.mu.Lock()
	for _, c := range ls.fari {
		c.wire.Close()
	}
	ls.mu.Unlock()
	if _, err := mgr.Fari(t.Context(), sid, convs["one"], send); !errors.Is(err, errFariClosed) {
		t.Fatalf("expected failed delivery, got %v", err)
	}
	fresh, err := mgr.Fari(t.Context(), sid, convs["one"], send)
	if err != nil || fresh.Count != 1 || fresh.Root == first.Root {
		t.Fatalf("expected fresh conversation after transport failure: %+v, err=%v", fresh, err)
	}
}
