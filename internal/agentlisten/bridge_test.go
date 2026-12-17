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
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/faricore/limits"
	"github.com/WillBeebe/nectere/internal/farirecord"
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
		alter(func(f *farirecord.Frame) { f.Config = "foreign" }),
		alter(func(f *farirecord.Frame) { f.From = "reader" }),
		alter(func(f *farirecord.Frame) { f.AgentSwarm = "wrong" }),
		alter(func(f *farirecord.Frame) { f.Kind = "unrecognized" }),
		alter(func(f *farirecord.Frame) { f.Tokens = make([]uint16, limits.FrameV1+1) }),
		bytes.Replace(raw, []byte("{"), []byte(`{"unknown":1,`), 1),
		bytes.Replace(raw, []byte("{"), []byte(`{"id":"duplicate",`), 1),
		bytes.Repeat([]byte{' '}, maxLine),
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
		if len(b) < maxLine {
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
