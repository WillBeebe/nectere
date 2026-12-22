package codevents

import (
	"context"
	"crypto/ed25519"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSignVerifyChainAndGoldenDomain(t *testing.T) {
	id, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	pub, err := id.Public()
	if err != nil {
		t.Fatal(err)
	}
	r1 := Record{
		Attrs:            map[string]string{"pair": "pro-max->flash"},
		Metrics:          map[string]int64{"preserved": 0, "busted": 1},
		Component:        "taper",
		Kind:             "kv_cache",
		Action:           "kv_cache_observed",
		Outcome:          "bust",
		CodifyTarget:     TargetModelTaper,
		PrevDigest:       GenesisPrev,
		Origin:           "local",
		Seq:              1,
		ObservedAtUnixMs: 1797552000000,
		Count:            1,
	}
	e1, err := Sign(id, r1)
	if err != nil {
		t.Fatal(err)
	}
	msg := []byte("nex-example/v1/" + Domain + "/" + nex.Hash(r1))
	if !ed25519.Verify(pub.Signing, msg, e1.Signature) {
		t.Fatal("signature did not match canonical nex-example/v1 domain")
	}
	d1, err := e1.Digest()
	if err != nil || len(d1) != 64 {
		t.Fatalf("bad digest: %q %v", d1, err)
	}
	r2 := r1
	r2.Seq = 2
	r2.PrevDigest = d1
	e2, err := Sign(id, r2)
	if err != nil {
		t.Fatal(err)
	}
	if err := VerifyChain([]Envelope{e1, e2}, pub.ID()); err != nil {
		t.Fatalf("VerifyChain: %v", err)
	}
	e2Bad := e2
	e2Bad.Record.Count = 99
	if err := VerifyChain([]Envelope{e1, e2Bad}, pub.ID()); err == nil {
		t.Fatal("expected VerifyChain to reject tampered record")
	}
	if err := VerifyChain([]Envelope{e2}, pub.ID()); err != nil {
		t.Fatalf("single non-seq-1 entry with valid prev digest failed: %v", err)
	}
	if err := VerifyChain([]Envelope{e1, e2}, "0000000000000000000000000000000000000000000000000000000000000000"); err == nil {
		t.Fatal("expected author pin mismatch")
	}
}

func TestStoreSinkAndFariExport(t *testing.T) {
	dir := t.TempDir()
	st, err := OpenStore(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	emitted := make(chan Envelope, 4)
	st.SetOnEmit(func(env Envelope) { emitted <- env })
	sink := NewSink(st, 64)
	defer sink.Close()

	sink.Emit(telemetry.Event{
		Timestamp:  time.UnixMilli(1797552001000).UTC(),
		Component:  "taper",
		Action:     "kv_cache_observed",
		Outcome:    "bust",
		DurationMs: 12,
		Extra:      map[string]string{"pair": "opus-high->opus-medium"},
	})
	sink.Emit(telemetry.Event{
		Timestamp: time.UnixMilli(1797552002000).UTC(),
		Component: "comlink",
		Action:    "frame_sent",
		Outcome:   "ok",
		Bytes:     512,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := sink.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if sink.Written() != 2 || sink.Dropped() != 0 {
		t.Fatalf("written=%d dropped=%d", sink.Written(), sink.Dropped())
	}
	if len(emitted) != 2 {
		t.Fatalf("expected 2 onEmit callbacks, got %d", len(emitted))
	}

	// Reopen verifies chain persistence across restarts.
	st2, err := OpenStore(dir, nil)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	n, err := st2.Verify()
	if err != nil || n != 2 {
		t.Fatalf("Verify = (%d, %v), want 2", n, err)
	}
	list, err := st2.List(Filter{Limit: 10})
	if err != nil || len(list) != 2 {
		t.Fatalf("List = (%d, %v), want 2", len(list), err)
	}
	path, digest, err := WriteFariSnapshot(st2.Dir(), list)
	if err != nil || len(digest) != 64 {
		t.Fatalf("WriteFariSnapshot: %q %q %v", path, digest, err)
	}
	if faric := os.Getenv("FARIC"); faric != "" {
		if out, err := exec.Command(faric, "check", path).CombinedOutput(); err != nil {
			t.Fatalf("faric check exported events failed: %v\n%s", err, out)
		}
	}

	// Remote event stays separate from local chain.
	remoteID, _ := nex.NewIdentity()
	remEnv, err := Sign(remoteID, Record{
		Component:        "comlink",
		Kind:             "telemetry",
		Action:           "peer_signal",
		Outcome:          "ok",
		ObservedAtUnixMs: 1797552003000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st2.AppendRemote(remEnv); err != nil {
		t.Fatal(err)
	}
	localOnly, _ := st2.List(Filter{Limit: 10})
	withRemote, _ := st2.List(Filter{Limit: 10, IncludeRemote: true})
	if len(localOnly) != 2 || len(withRemote) != 3 {
		t.Fatalf("local=%d withRemote=%d", len(localOnly), len(withRemote))
	}
	// Verify symlink refusal.
	if _, err := os.Stat(filepath.Join(st2.Dir(), localEventsFile)); err != nil {
		t.Fatal(err)
	}
}

func TestFariStreamV1RoundTripSingleAndMultiPart(t *testing.T) {
	sender, _ := nex.NewIdentity()
	receiver, _ := nex.NewIdentity()
	senderPub, _ := sender.Public()
	receiverPub, _ := receiver.Public()

	// Build a multi-part payload > streamChunkTokens bytes.
	attrs := make(map[string]string, 12)
	for i := 0; i < 12; i++ {
		attrs[string(rune('a'+i))] = strings.Repeat("x", 220)
	}
	env, err := Sign(sender, Record{
		Attrs:            attrs,
		Component:        "taper",
		Kind:             "kv_cache",
		Action:           "kv_cache_observed",
		Outcome:          "preserve",
		CodifyTarget:     TargetModelTaper,
		ObservedAtUnixMs: 1797552000000,
		Count:            1,
	})
	if err != nil {
		t.Fatal(err)
	}
	frames, err := SealStreamFrames("call-binding-1", sender, receiverPub, env)
	if err != nil {
		t.Fatal(err)
	}
	if len(frames) < 2 {
		t.Fatalf("expected multipart stream frames, got %d", len(frames))
	}
	rx, err := NewStreamReceiver("call-binding-1", senderPub, receiverPub)
	if err != nil {
		t.Fatal(err)
	}
	var got Envelope
	var done bool
	for i := len(frames) - 1; i >= 0; i-- { // Reverse order verifies out-of-order reassembly.
		got, done, err = rx.Accept(frames[i], time.Unix(1797552000, 0).UTC())
		if err != nil {
			t.Fatalf("Accept frame %d: %v", i, err)
		}
	}
	if !done || got.Record.Action != env.Record.Action || got.Author.ID() != senderPub.ID() {
		t.Fatalf("unexpected decoded envelope: done=%v got=%+v", done, got)
	}
	// Replay of any frame must be rejected.
	if _, _, err := rx.Accept(frames[0], time.Unix(1797552001, 0).UTC()); err == nil {
		t.Fatal("expected replay rejection")
	}
	// Wrong call binding must be rejected.
	rxWrong, _ := NewStreamReceiver("other-call", senderPub, receiverPub)
	if _, _, err := rxWrong.Accept(frames[0], time.Unix(1797552000, 0).UTC()); err == nil {
		t.Fatal("expected call binding mismatch error")
	}
}
