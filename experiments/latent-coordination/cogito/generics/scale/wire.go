package main

import (
	"errors"
	"fmt"

	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

func encode(id, depth int) ([]uint16, error) {
	if id < 0 || depth < 1 || depth > maxDepth || id >= size(depth) {
		return nil, errors.New("invalid path ID or depth")
	}
	if id < 65536 {
		return []uint16{uint16(id)}, nil
	}
	return []uint16{uint16(id >> 16), uint16(id)}, nil
}

func decode(w []uint16, depth int) (int, error) {
	if len(w) != 1 && (len(w) != 2 || w[0] == 0) {
		return -1, errors.New("noncanonical path ID")
	}
	id := 0
	for _, v := range w {
		id = (id << 16) + int(v)
	}
	if depth < 1 || depth > maxDepth || id >= size(depth) {
		return -1, errors.New("path ID out of range")
	}
	return id, nil
}

type peers struct {
	key              nex.Identity
	sender, receiver nex.Public
	depth            int
}

func must[T any](x T, err error) T {
	if err != nil {
		panic(err)
	}
	return x
}

func newPeers(depth int) peers {
	key := must(nex.NewIdentity())
	peer := must(nex.NewIdentity())
	return peers{key, must(key.Public()), must(peer.Public()), depth}
}

func (p peers) stream(seq int) *fari.Stream {
	vocab := fmt.Sprintf("cogitamus/follow/v2/teach/path-id:zero-based;length:1..%d;roles:0,1,2,3;order:length-then-lexicographic;uint16:shortest-big-endian", p.depth)
	return must(fari.NewV1(fmt.Sprintf("scale-%08d", seq), nex.Hash(vocab), p.sender, p.receiver))
}

func (p peers) send(seq, id int) (opened, words, bytes int) {
	tokens := must(encode(id, p.depth))
	tx, rx := p.stream(seq), p.stream(seq)
	packet, sent, err := tx.SignAs(p.sender.ID(), p.key, "teach", tokens, "")
	if err != nil {
		panic(err)
	}
	got := must(rx.Open(p.sender.ID(), packet))
	if got.ID != sent.ID || got.Sender != p.sender.ID() || got.Kind != "teach" ||
		got.ReplyTo != "" || got.Seq != 1 || rx.Root() != tx.Root() {
		panic("invalid signed lesson")
	}
	opened = must(decode(got.Tokens, p.depth))
	if id != opened {
		panic("wrong path")
	}
	return opened, len(got.Tokens), len(packet)
}
