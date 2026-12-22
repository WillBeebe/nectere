package main

import (
	"fmt"

	paths "github.com/WillBeebe/nectere/v2/cogitamus/graph"
	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

func encode(id, depth int) ([]uint16, error)         { return paths.Encode(id, depth) }
func decode(tokens []uint16, depth int) (int, error) { return paths.Decode(tokens, depth) }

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
