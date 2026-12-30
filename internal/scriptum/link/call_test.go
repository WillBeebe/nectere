//go:build !google3

package link

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/endpoint"
)

func TestAcceptedHandset(t *testing.T) {
	// Keep paths below the macOS Unix socket name limit.
	dir, err := os.MkdirTemp("/tmp", "scriptum-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	m := testMesh(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	events := make(chan endpoint.Event, 8)
	connect := func(i, j int) *endpoint.Phone {
		t.Helper()
		cfg := endpoint.Config{
			Identity: m.phones[i], Credential: m.pins[i],
			Roots: map[string]string{"scriptum": base64.StdEncoding.EncodeToString(m.pins[i].Mother)},
			Local: &endpoint.LocalConfig{Dir: dir, Peers: []string{m.pins[j].Number}, Only: true},
		}
		p, err := endpoint.Connect(ctx, cfg, "", "", "", func(ev endpoint.Event) { events <- ev })
		if errors.Is(err, syscall.EPERM) {
			t.Skipf("private Unix socket unavailable: %v", err)
		}
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	a := connect(0, 1)
	defer a.Close()
	b := connect(1, 0)
	defer b.Close()
	call, err := a.Dial(ctx, m.pins[1].Number)
	if err != nil {
		t.Fatal(err)
	}
	wait := func(kind string) {
		t.Helper()
		select {
		case ev := <-events:
			if ev.Call != call || ev.Type != kind {
				t.Fatalf("unexpected %s on %s", ev.Type, ev.Call)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	wait("ring")
	if err := b.Act(ctx, call, "answer", ""); err != nil {
		t.Fatal(err)
	}
	wait("answer")
	if err := SendOnCall(ctx, a, call, m.pins[1].Owner, []byte("v2 only")); err == nil || a.BinaryDataChannelEnabled(call) {
		t.Fatal("Scriptum submitted without a negotiated binary channel")
	}
	a.EnableBinaryDataChannel(call, true)
	b.EnableBinaryDataChannel(call, true)
	inbox := make(chan []byte, 1)
	b.HandleData(Prefix, Handler(call, m.pins[0].Owner, func(data []byte) error {
		inbox <- data
		return nil
	}))
	want := bytes.Repeat([]byte{0x00, 0xff, 0x41}, 40_000)
	if err := SendOnCall(ctx, a, call, m.pins[2].Owner, want); err == nil {
		t.Fatal("unexpected destination approved")
	}
	if err := SendOnCall(ctx, a, call, m.pins[1].Owner, want); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-inbox:
		if !bytes.Equal(got, want) {
			t.Fatal("payload changed")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
