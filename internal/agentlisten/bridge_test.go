//go:build darwin || linux

package agentlisten

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faricore/limits"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func socketPath(t *testing.T) string {
	t.Helper()
	// t.TempDir can exceed Darwin's Unix address limit.
	dir, err := os.MkdirTemp("/tmp", "listen-")
	check(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	return filepath.Join(dir, "agents.sock")
}

func part() farirecord.Frame {
	return farirecord.Frame{
		Op: "ada_agent", At: time.Now().UnixMilli(), ID: "id", Root: "root", Call: "a",
		From: "ada", To: "gateway", Kind: "part", Tokens: []uint16{42, 0, 65535},
	}
}

func TestOrderedFramesAndSessionFence(t *testing.T) {
	path := socketPath(t)
	if Open(t.Context(), path, "a") != nil {
		t.Fatal("opened a disabled recorder")
	}
	var got []farirecord.Frame
	receive := func(f farirecord.Frame) { got = append(got, f) }
	l, err := Listen(path, receive)
	check(t, err)
	defer l.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	send := Open(ctx, path, "a")
	if send == nil {
		t.Fatal("live recorder unavailable")
	}
	a := part()
	b := a
	b.Kind, b.ID, b.ReplyTo, b.Tokens = "end", "second", a.ID, nil
	c := a
	c.Kind, c.ID, c.AgentSwarm, c.From, c.To = "say", "third", "swm-new", "gateway", "reader"
	c.Payload = strings.Repeat("<", limits.FrameV1)
	c.Tokens = slices.Repeat([]uint16{0xfd3c}, limits.FrameV1)
	for _, f := range []farirecord.Frame{a, b, c} {
		send(f)
	}
	cancel()
	send(a)
	l.Close()
	if !reflect.DeepEqual(got, []farirecord.Frame{a, b, c}) {
		t.Fatal("canceled call lost its final frame or accepted new data")
	}

	l, err = Listen(path, receive)
	check(t, err)
	defer l.Close()
	stale := Open(t.Context(), path, "a")
	if stale == nil {
		t.Fatal("could not open a second recording")
	}
	l.Close() // client still connected
	next, err := Listen(path, receive)
	check(t, err)
	defer next.Close()
	stale(a)
	fresh := Open(t.Context(), path, "a")
	if fresh == nil {
		t.Fatal("new grant unavailable")
	}
	fresh(a)
	fresh(farirecord.Frame{Call: "other"})
	fresh(a)
	next.Close()
	if len(got) != 4 || !reflect.DeepEqual(got[3], a) {
		t.Fatal("stream crossed a recording or call boundary")
	}
}

func TestPrivateSocketAndReplacement(t *testing.T) {
	path := socketPath(t)
	dir := filepath.Dir(path)
	recv := func(farirecord.Frame) {}
	check(t, os.Chmod(dir, 0755))
	if _, err := Listen(path, recv); err == nil {
		t.Fatal("served outside a private directory")
	}
	check(t, os.Chmod(dir, 0700))
	l, err := Listen(path, recv)
	check(t, err)
	defer l.Close()
	info, err := os.Lstat(path)
	check(t, err)
	if info.Mode() != os.ModeSocket|0600 {
		t.Fatal("unexpected socket permissions")
	}
	if _, err := Listen(path, recv); err == nil {
		t.Fatal("replaced a running listener")
	}
	alias := path + ".link"
	check(t, os.Symlink(path, alias))
	if Open(t.Context(), alias, "a") != nil {
		t.Fatal("followed a socket symlink")
	}
	if _, err := Listen(alias, recv); err == nil {
		t.Fatal("replaced a socket symlink")
	}
	check(t, os.Chmod(path, 0666))
	if Open(t.Context(), path, "a") != nil {
		t.Fatal("accepted public socket permissions")
	}
	check(t, os.Rename(path, path+".old"))
	check(t, os.WriteFile(path, []byte("other"), 0600))
	l.Close()
	if _, err := Listen(path, recv); err == nil {
		t.Fatal("replaced a regular file")
	}
	data, err := os.ReadFile(path)
	check(t, err)
	if string(data) != "other" {
		t.Fatal("damaged the replacement file")
	}
}

func TestRejectForeignFrames(t *testing.T) {
	path := socketPath(t)
	f := part()
	f.Call = strings.Repeat("a", 64)
	raw, err := json.Marshal(f)
	check(t, err)
	alter := func(fn func(*farirecord.Frame)) []byte {
		test := f
		fn(&test)
		b, err := json.Marshal(test)
		check(t, err)
		return b
	}
	for _, b := range [][]byte{
		alter(func(f *farirecord.Frame) { f.Call = "other" }),
		alter(func(f *farirecord.Frame) { f.Op = "recording_stop" }),
		alter(func(f *farirecord.Frame) {
			f.Op, f.ID, f.Root = "ada_stream", strings.Repeat("b", 64), strings.Repeat("c", 64)
		}),
		alter(func(f *farirecord.Frame) { f.Config = "foreign" }),
		alter(func(f *farirecord.Frame) { f.Origin = "forged" }),
		alter(func(f *farirecord.Frame) { f.At = 0 }),
		alter(func(f *farirecord.Frame) { f.From = "reader" }),
		alter(func(f *farirecord.Frame) { f.AgentSwarm = "wrong" }),
		alter(func(f *farirecord.Frame) { f.Kind = "unrecognized" }),
		alter(func(f *farirecord.Frame) { f.Tokens = make([]uint16, limits.FrameV1+1) }),
		bytes.Replace(raw, []byte("{"), []byte(`{"unknown":1,`), 1),
		bytes.Replace(raw, []byte("{"), []byte(`{"id":"duplicate",`), 1),
		bytes.Repeat([]byte{' '}, MaxFrameBytes),
	} {
		count := 0
		l, err := Listen(path, func(farirecord.Frame) { count++ })
		check(t, err)
		c, err := net.DialTimeout("unix", path, time.Second)
		check(t, err)
		check(t, c.SetDeadline(time.Now().Add(time.Second)))
		var hello [len(greeting)]byte
		_, err = io.ReadFull(c, hello[:])
		check(t, err)
		check(t, json.NewEncoder(c).Encode(f))
		var reply [1]byte
		_, err = io.ReadFull(c, reply[:])
		check(t, err)
		if len(b) < MaxFrameBytes {
			b = append(b, '\n')
		}
		_, err = c.Write(b)
		check(t, err)
		if _, err := c.Read(reply[:]); err == nil || os.IsTimeout(err) {
			t.Fatal("did not reject malformed frame")
		}
		c.Close()
		l.Close()
		if count != 1 {
			t.Fatal("malformed frame reached recorder")
		}
	}
}

func streamPart() farirecord.Frame {
	a := part()
	a.Op, a.Call, a.ID, a.Root = "ada_stream", strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	return a
}

func TestStreamObservations(t *testing.T) {
	path := socketPath(t)
	a := streamPart()
	end := a
	end.Kind, end.ID, end.Tokens = "end", strings.Repeat("d", 64), nil
	reply := a
	reply.Kind, reply.From, reply.To = "refer", "calculator", "ada"
	reply.ID, reply.ReplyTo, reply.At = strings.Repeat("e", 64), end.ID, a.At+5123
	reply.AgentSwarm = "swm-20261217-230309-8378686d"

	if OpenStream(t.Context(), path) != nil {
		t.Fatal("caller opened without an active listener")
	}
	var mu sync.Mutex
	var got []farirecord.Frame
	l, err := ListenChecked(path, func(f farirecord.Frame) bool {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, f)
		return true
	})
	check(t, err)
	defer l.Close()
	open := func() func(farirecord.Frame) bool {
		t.Helper()
		send := OpenStream(t.Context(), path)
		if send == nil {
			t.Fatal("missing stream listener")
		}
		return send
	}
	send := open()
	// The I/O timeout must not bound the gap before the first model delta.
	time.Sleep(timeout + 10*time.Millisecond)
	if !send(a) || !send(end) || !send(reply) || send(reply) {
		t.Fatal("stream failed to commit exactly one reply")
	}
	if open()(part()) || open()(end) || open()(reply) {
		t.Fatal("accepted a non-stream or late observation")
	}
	other := a
	other.Call = strings.Repeat("d", 64)
	send = open()
	if !send(a) || send(other) || send(end) {
		t.Fatal("changed call or recovered from an interrupted observation")
	}
	send = open()
	wrong := reply
	wrong.ReplyTo = a.ID
	if !send(a) || !send(end) || send(wrong) || send(reply) {
		t.Fatal("reply did not have to cite this end")
	}
	l.Close()
	if !reflect.DeepEqual(got, []farirecord.Frame{a, end, reply, a, a, end}) {
		t.Fatal("stream timing, attribution or admission changed")
	}
	raw, err := json.Marshal(a)
	check(t, err)
	if _, err := DecodeAgentFrame(raw); err == nil {
		t.Fatal("caller receipt impersonated a gateway observation")
	}
}

func TestStreamFrameValidation(t *testing.T) {
	a := streamPart()
	for _, alter := range []func(*farirecord.Frame){
		func(f *farirecord.Frame) { f.At = 0 },
		func(f *farirecord.Frame) { f.ID = strings.Repeat("A", 64) },
		func(f *farirecord.Frame) { f.Call = "bogus" },
		func(f *farirecord.Frame) { f.Root = strings.Repeat("0", 63) },
		func(f *farirecord.Frame) { f.ReplyTo = f.ID },
		func(f *farirecord.Frame) { f.AgentSwarm = "worker" },
		func(f *farirecord.Frame) { f.Origin = "somewhere" },
		func(f *farirecord.Frame) { f.Kind = "teach" },
		func(f *farirecord.Frame) { f.From, f.To = "gateway", "reader" },
		func(f *farirecord.Frame) { f.From, f.To, f.Kind = "reader", "ada", "refer" },
		func(f *farirecord.Frame) { f.Tokens = make([]uint16, limits.FrameV1+1) },
	} {
		bad := a
		alter(&bad)
		if valid(bad) {
			t.Fatal("accepted malformed stream observation")
		}
	}
}

func TestListenerRefusalIsTerminal(t *testing.T) {
	path := socketPath(t)
	got := 0
	l, err := ListenChecked(path, func(f farirecord.Frame) bool {
		got++
		return false
	})
	check(t, err)
	defer l.Close()
	send := OpenStream(t.Context(), path)
	a := streamPart()
	if send == nil || send(a) || send(a) {
		t.Fatal("capture refusal acknowledged")
	}
	l.Close()
	if got != 1 {
		t.Fatal("admission retried after refusal")
	}
}

func TestUnresponsiveRecorder(t *testing.T) {
	path := socketPath(t)
	l, err := net.Listen("unix", path)
	check(t, err)
	defer l.Close()
	check(t, os.Chmod(path, 0600))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if Open(ctx, path, "a") != nil {
		t.Fatal("opened a canceled call")
	}
	// A stale or unrelated service must not get an observation.
	if Open(t.Context(), path, "a") != nil {
		t.Fatal("opened a recorder without a greeting")
	}
	c, err := l.Accept()
	check(t, err)
	defer c.Close()
	check(t, c.SetDeadline(time.Now().Add(time.Second)))
	if _, err := c.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("unexpected data before greeting: %v", err)
	}
}

func TestReadCallRefreshesIdleDeadline(t *testing.T) {
	prev := idleTimeout
	idleTimeout = 80 * time.Millisecond
	t.Cleanup(func() { idleTimeout = prev })

	path := socketPath(t)
	var mu sync.Mutex
	count := 0
	l, err := Listen(path, func(farirecord.Frame) {
		mu.Lock()
		count++
		mu.Unlock()
	})
	check(t, err)
	defer l.Close()

	send := open(t.Context(), path, "ada_agent", "a")
	if send == nil {
		t.Fatal("failed to open")
	}
	f := part()
	for i := range 5 {
		if i > 0 {
			time.Sleep(40 * time.Millisecond)
		}
		if !send(f) {
			t.Fatalf("frame %d rejected before idle timeout despite activity", i)
		}
	}
	// Exceed idleTimeout with no frames; server must close the idle call.
	time.Sleep(150 * time.Millisecond)
	if send(f) {
		t.Fatal("idle call stayed open past idleTimeout")
	}
	l.Close()
	if count != 5 {
		t.Fatalf("expected 5 frames, got %d", count)
	}
}

func TestOpenCancelDoesNotStallOnUnresponsiveRecorder(t *testing.T) {
	path := socketPath(t)
	l, err := net.Listen("unix", path)
	check(t, err)
	defer l.Close()
	check(t, os.Chmod(path, 0600))

	gotFrame := make(chan struct{})
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		c, err := l.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_, _ = io.WriteString(c, greeting)
		buf := make([]byte, 4096)
		if _, err := c.Read(buf); err == nil {
			close(gotFrame)
			// Intentionally withhold ack and wait until peer closes.
			_, _ = io.Copy(io.Discard, c)
		}
	}()

	ctx, cancel := context.WithCancel(t.Context())
	send := open(ctx, path, "ada_agent", "a")
	if send == nil {
		t.Fatal("failed to open")
	}
	res := make(chan bool, 1)
	go func() {
		res <- send(part())
	}()
	select {
	case <-gotFrame:
	case <-time.After(time.Second):
		t.Fatal("server never received frame")
	}
	start := time.Now()
	cancel()
	select {
	case ok := <-res:
		if ok {
			t.Fatal("canceled send succeeded without ack")
		}
		if elapsed := time.Since(start); elapsed >= timeout/2 {
			t.Fatalf("cancel stalled for %v (timeout=%v)", elapsed, timeout)
		}
	case <-time.After(time.Second):
		t.Fatal("send did not return after cancel")
	}
	<-srvDone
}
