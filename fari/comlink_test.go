//go:build !google3

package fari_test

import (
	"context"
	"encoding/base64"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/handset"
	"github.com/WillBeebe/fari/wire/million"
	"github.com/WillBeebe/fari/wire/picture"
	"github.com/WillBeebe/nectere/v2/fari"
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

	// Verify v1 framing (PrefixV1), 4,096-token delivery, and cross-prefix rejection on the same call.
	pv1 := newPairWithProtocol(t, fari.ProtocolV1)
	var epV1 [2]*fari.Endpoint
	inboxV1 := make(chan fari.Frame, 2)
	for i, phone := range []*handset.Phone{a, b} {
		pv1.ends[i], err = fari.NewV1(call, nex.Hash("bundle-v1"), pv1.pubs[0], pv1.pubs[1])
		if err != nil {
			t.Fatal(err)
		}
		peer := []nex.Public{right, left}[i]
		epV1[i], err = pv1.ends[i].Bind(phone, peer, pv1.pubs[1-i])
		if err != nil {
			t.Fatal(err)
		}
		hV1 := epV1[i].Handler(func(f fari.Frame) { inboxV1 <- f })
		if _, err := hV1(call, peer, []byte(fari.PrefixV0+"{}")); err == nil {
			t.Fatal("v1 handler accepted v0 prefix")
		}
		phone.HandleData(fari.PrefixV1, hV1)
	}
	if _, err := endpoints[0].Handler(func(fari.Frame) {})(call, right, []byte(fari.PrefixV1+"{}")); err == nil {
		t.Fatal("v0 handler accepted v1 prefix")
	}
	big := slices.Repeat([]uint16{65535}, fari.MaxTokensV1)
	sentV1, err := epV1[0].Send(ctx, pv1.keys[0], "say", big, "")
	if err != nil {
		t.Fatalf("v1 send 4096 tokens: %v", err)
	}
	select {
	case gotV1 := <-inboxV1:
		if !reflect.DeepEqual(sentV1, gotV1) || len(gotV1.Tokens) != fari.MaxTokensV1 || pv1.ends[0].Root() != pv1.ends[1].Root() {
			t.Fatalf("v1 comlink mismatch: len=%d", len(gotV1.Tokens))
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// Media prefixes coexist with the v0 and v1 handlers on this answered call.
	tx := fari.MediaRoute{Call: call, Segment: "run-1/source-1/lesson-1/0", PeerPhone: right, Sender: p.pubs[0], Receiver: p.pubs[1]}
	rx := tx
	rx.PeerPhone = left
	frames := make(chan picture.Words, 1)
	handler, err := rx.BindVideoReceiver(b, func(f picture.Words) { frames <- f })
	if err != nil {
		t.Fatal(err)
	}
	b.HandleData(fari.VideoPrefix, handler)
	send, err := tx.BindVideoSender(a)
	if err != nil {
		t.Fatal(err)
	}
	var frame picture.Words
	frame[0][0], frame[143][7] = 65536, million.Count-1
	if err := send(ctx, p.keys[0], frame); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-frames:
		if got != frame {
			t.Fatal("picture changed in transit")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
