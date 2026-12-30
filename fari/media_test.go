//go:build !google3

package fari_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/WillBeebe/comlink/delivery"
	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/fari/wire/million"
	"github.com/WillBeebe/fari/wire/picture"
	"github.com/WillBeebe/fari/wire/spectral"
	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Exercise the same binding without relying on native sockets.
type mediaPhone struct {
	peer    nex.Public
	closed  bool
	fail    error
	packets [][]byte
}

func (p *mediaPhone) BindBinaryCall(call string, peer nex.Public, enable bool) (endpoint.BinaryCall, error) {
	if call != "answered" || peer.ID() != p.peer.ID() || enable || p.closed {
		return nil, endpoint.ErrDataChannelClosed
	}
	return p, nil
}
func (p *mediaPhone) Ready() bool { return !p.closed }
func (p *mediaPhone) SendData(_ context.Context, data []byte) (delivery.Envelope, error) {
	p.packets = append(p.packets, slices.Clone(data))
	return delivery.Envelope{}, p.fail
}

func mediaPeers(t *testing.T) (nex.Identity, fari.MediaRoute, *mediaPhone, fari.MediaRoute, *mediaPhone) {
	t.Helper()
	auth, phones := newPair(t), newPair(t)
	a := fari.MediaRoute{Call: "answered", Segment: "source-1/lesson-2/run-3/0", PeerPhone: phones.pubs[1], Sender: auth.pubs[0], Receiver: auth.pubs[1]}
	b := a
	b.PeerPhone = phones.pubs[0]
	return auth.keys[0], a, &mediaPhone{peer: a.PeerPhone}, b, &mediaPhone{peer: b.PeerPhone}
}

func TestMediaRoutes(t *testing.T) {
	k, a, left, b, right := mediaPeers(t)
	audio, err := a.BindAudioSender(left)
	if err != nil {
		t.Fatal(err)
	}
	video, err := a.BindVideoSender(left)
	if err != nil {
		t.Fatal(err)
	}
	word := million.Word{0, 1, 63, 64, 65535, 65536, 999998, 999999}
	var frame picture.Words
	for i := range frame {
		frame[i] = word
		frame[i][0] = million.ID(i)
	}
	if err := audio(t.Context(), k, word); err != nil {
		t.Fatal(err)
	}
	if err := video(t.Context(), k, frame); err != nil {
		t.Fatal(err)
	}
	if len(left.packets) != 2 {
		t.Fatalf("expected one packet per observation, got %d", len(left.packets))
	}
	var words []million.Word
	var frames []picture.Words
	hear, err := b.BindAudioReceiver(right, func(w million.Word) { words = append(words, w) })
	if err != nil {
		t.Fatal(err)
	}
	watch, err := b.BindVideoReceiver(right, func(f picture.Words) { frames = append(frames, f) })
	if err != nil {
		t.Fatal(err)
	}
	for i, handler := range []endpoint.DataHandler{hear, watch} {
		if _, err := handler(b.Call, b.PeerPhone, left.packets[i]); err != nil {
			t.Fatal(err)
		}
		if _, err := handler(b.Call, b.PeerPhone, left.packets[i]); err == nil {
			t.Fatal("accepted replay")
		}
	}
	if !slices.Equal(words, []million.Word{word}) || !slices.Equal(frames, []picture.Words{frame}) {
		t.Fatal("observation changed or replay reached receiver")
	}

	// The existing Nectere v1 reader must still understand the signed audio turn.
	reader, err := fari.NewV1(nex.Hash([]string{"nectere/media/v1", a.Call, a.Segment}), spectral.Bundle, a.Sender, a.Receiver)
	if err != nil {
		t.Fatal(err)
	}
	raw, ok := bytes.CutPrefix(left.packets[0], []byte(fari.AudioPrefix))
	if !ok {
		t.Fatal("missing audio prefix")
	}
	turn, err := reader.Open(a.Sender.ID(), raw)
	if err != nil || len(turn.Tokens) != 40 {
		t.Fatalf("generic v1 read: %v", err)
	}
	if got, err := million.FromTokens(turn.Tokens); err != nil || got != word {
		t.Fatal("incompatible v1 word")
	}
}

func TestMediaFailureRetiresSegment(t *testing.T) {
	k, a, left, b, right := mediaPeers(t)
	send, err := a.BindVideoSender(left)
	if err != nil {
		t.Fatal(err)
	}
	if err := send(t.Context(), k, picture.Words{}); err != nil {
		t.Fatal(err)
	}
	raw := left.packets[0]
	malicious := slices.Clone(raw)
	for i := range 4 {
		malicious[len(fari.VideoPrefix)+i] = 255
	}
	for _, bad := range [][]byte{[]byte(fari.PrefixV1), []byte(fari.VideoPrefix), malicious, raw[:len(raw)-1]} {
		receive, err := b.BindVideoReceiver(right, func(picture.Words) { t.Fatal("released invalid frame") })
		if err != nil {
			t.Fatal(err)
		}
		if _, err := receive(b.Call, b.PeerPhone, bad); err == nil {
			t.Fatal("accepted corrupt frame")
		}
		if _, err := receive(b.Call, b.PeerPhone, raw); !errors.Is(err, picture.ErrClosed) {
			t.Fatalf("continued damaged segment: %v", err)
		}
	}
	left.fail = errors.New("uncertain")
	if err := send(t.Context(), k, picture.Words{}); !errors.Is(err, left.fail) {
		t.Fatal("lost transport error", err)
	}
	if err := send(t.Context(), k, picture.Words{}); !errors.Is(err, picture.ErrClosed) || len(left.packets) != 2 {
		t.Fatal("continued after uncertain delivery", err)
	}
}

func TestMediaPinsAndBounds(t *testing.T) {
	k, a, left, b, right := mediaPeers(t)
	send, err := a.BindAudioSender(left)
	if err != nil {
		t.Fatal(err)
	}
	if err := send(t.Context(), k, million.Word{}); err != nil {
		t.Fatal(err)
	}
	if err := send(t.Context(), k, million.Word{1000000}); err == nil || len(left.packets) != 1 {
		t.Fatal("sent out-of-range glyph")
	}
	for _, field := range []string{"source", "author", "call", "phone", "closed"} {
		t.Run(field, func(t *testing.T) {
			pins := b
			if field == "source" {
				pins.Segment = "other"
			}
			if field == "author" {
				pins.Receiver, pins.Sender = pins.Sender, pins.Receiver
			}
			receive, err := pins.BindAudioReceiver(right, func(million.Word) { t.Fatal("incorrect pins accepted") })
			if err != nil {
				t.Fatal(err)
			}
			if field == "call" {
				pins.Call = "other"
			}
			if field == "phone" {
				pins.PeerPhone = a.PeerPhone
			}
			if field == "closed" {
				right.closed = true
			}
			if _, err := receive(pins.Call, pins.PeerPhone, left.packets[0]); err == nil {
				t.Fatal("missing binding check")
			}
		})
	}
	a.PeerPhone = a.Sender
	if _, err := a.BindAudioSender(left); err == nil {
		t.Fatal("author accepted as phone")
	}
}
