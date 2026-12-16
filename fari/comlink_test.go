//go:build !google3

package fari_test

import (
	"context"
	"encoding/base64"
	"errors"
	"os"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/handset"
	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
)

// The caller owns the answered call, its event loop and its cleanup.
func ExampleStream_Bind() {
	connect := func(phone *handset.Phone, call, bundle string, a, b, peerPhone nex.Public, receive func(fari.Frame)) (*fari.Endpoint, error) {
		s, err := fari.New(call, bundle, a, b)
		if err != nil {
			return nil, err
		}
		phone.EnableBinaryDataChannel(call, true)
		endpoint, err := s.Bind(phone, peerPhone, b)
		if err != nil {
			return nil, err
		}
		phone.HandleData(fari.Prefix, endpoint.Handler(receive))
		return endpoint, nil
	}
	_ = connect
}

func TestAcceptedComlinkCall(t *testing.T) {
	// Short local-only paths fit the macOS Unix domain socket name limit.
	dir, err := os.MkdirTemp("/tmp", "fari-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	issuer, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	events := make(chan handset.Event, 8)
	number := func(seat string) string { return "fari0000" + strings.Repeat(seat, 120) }
	connect := func(self, peer string) *handset.Phone {
		t.Helper()
		key, err := circuit.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		pub, err := key.Public()
		if err != nil {
			t.Fatal(err)
		}
		cred, err := circuit.Mint(issuer, number(self), pub)
		if err != nil {
			t.Fatal(err)
		}
		cfg := handset.Config{
			Identity: key, Credential: cred,
			Roots: map[string]string{"fari0000": base64.StdEncoding.EncodeToString(cred.Mother)},
			Local: &handset.LocalConfig{Dir: dir, Peers: []string{number(peer)}, Only: true},
		}
		p, err := handset.Connect(ctx, cfg, "", "", "", func(ev handset.Event) { events <- ev })
		if errors.Is(err, syscall.EPERM) {
			t.Skipf("Unix sockets unavailable: %v", err)
		}
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	a := connect("a", "b")
	defer a.Close()
	b := connect("b", "a")
	defer b.Close()
	call, err := a.Dial(ctx, number("b"))
	if err != nil {
		t.Fatal(err)
	}
	wait := func(kind string) {
		t.Helper()
		select {
		case ev := <-events:
			if ev.Call != call || ev.Type != kind {
				t.Fatalf("expected %s on %s, got %s on %s", kind, call, ev.Type, ev.Call)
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
	p := newPair(t)
	left, right := a.Config.Credential.Owner, b.Config.Credential.Owner
	if _, err := p.ends[0].Bind(a, right, p.pubs[1]); err == nil {
		t.Fatal("bound stream from a different call")
	}
	var endpoints [2]*fari.Endpoint
	inbox := make(chan fari.Frame, 2)
	for i, phone := range []*handset.Phone{a, b} {
		p.ends[i], err = fari.New(call, nex.Hash("bundle"), p.pubs[0], p.pubs[1])
		if err != nil {
			t.Fatal(err)
		}
		peer := []nex.Public{right, left}[i]
		if _, err := p.ends[i].Bind(phone, peer, p.pubs[1-i]); err == nil {
			t.Fatal("bound before enabling binary data")
		}
		phone.EnableBinaryDataChannel(call, true)
		if _, err := p.ends[i].Bind(phone, p.pubs[1-i], p.pubs[1-i]); err == nil {
			t.Fatal("accepted author key as handset pin")
		}
		if _, err := p.ends[i].Bind(phone, peer, peer); err == nil {
			t.Fatal("accepted handset pin as author key")
		}
		endpoints[i], err = p.ends[i].Bind(phone, peer, p.pubs[1-i])
		if err != nil {
			t.Fatal(err)
		}
		handler := endpoints[i].Handler(func(f fari.Frame) { inbox <- f })
		if _, err := handler(call, peer, []byte(fari.Prefix+"{}")); err == nil {
			t.Fatal("accepted invalid envelope")
		}
		phone.HandleData(fari.Prefix, handler)
	}
	if _, err := endpoints[0].Send(ctx, p.keys[1], "say", []uint16{1}, ""); err == nil || p.ends[0].Count() != 0 {
		t.Fatal("signed with peer key")
	}
	var reply string
	for i, kind := range []string{"say", "which", "clarify"} {
		sent, err := endpoints[i%2].Send(ctx, p.keys[i%2], kind, []uint16{uint16(i)}, reply)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-inbox:
			if !reflect.DeepEqual(sent, got) || p.ends[0].Root() != p.ends[1].Root() {
				t.Fatalf("divergent histories: sent %+v, got %+v", sent, got)
			}
			reply = got.ID
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
