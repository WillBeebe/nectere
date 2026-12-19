//go:build !google3

package consilium

import (
	"context"
	"errors"
	"testing"

	n "github.com/WillBeebe/memoria/neighborhood"
	p "github.com/WillBeebe/memoria/neighborhood/partners"
	_ "modernc.org/sqlite"
)

func TestTwoSwarmsFailClosed(t *testing.T) {
	ctx := t.Context()
	pair, err := New(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer pair.Close()
	room := n.NewRoom()
	for i := range room.Counts {
		room.Counts[i][0][1] = 200
		room.Counts[i][1][6] = 200
	}
	model, err := room.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	r, err := p.New(model, 37, p.ResponsiveCouncil)
	if err != nil {
		t.Fatal(err)
	}
	before := r.Routes()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := pair.Discuss(cancelled, r, 0); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	d, err := pair.Discuss(ctx, r, 0)
	if err != nil || d.Peer != int(before[0]) {
		t.Fatal(d, err)
	}
	if pair.ends[0].id == pair.ends[1].id {
		t.Fatal("same swarm")
	}
	var roots [2]string
	for i, e := range pair.ends {
		entries, _, err := pair.manager.ReadBoard(e.id, e.owner, 0, "coordinator", "", "", 20)
		if err != nil {
			t.Fatal(err)
		}
		for _, msg := range entries {
			if msg.ThreadID == "consilium" {
				if roots[i] != "" {
					t.Fatal("duplicate post")
				}
				roots[i] = msg.Meta["fari_root"]
			}
		}
		if roots[i] == "" {
			t.Fatal("missing Fari receipt", i)
		}
	}
	if roots[0] == roots[1] {
		t.Fatal("repeated receipt")
	}
	if err := pair.wire.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := pair.Discuss(ctx, r, 0); err == nil {
		t.Fatal("lost message silently accepted")
	}
	if r.Last() != 0 || r.Routes() != before {
		t.Fatal("deliberation trained the reader")
	}
	if err := pair.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := pair.Discuss(ctx, r, 0); err == nil {
		t.Fatal("closed pair")
	}
}

// Compare one open search. Both paths leave memory untouched. The board
// measurement includes the two accepted posts and the loopback call.
func BenchmarkDiscussion(b *testing.B) {
	room := n.NewRoom()
	for i := range room.Counts {
		room.Counts[i][0][1] = 200
		room.Counts[i][1][6] = 200
	}
	model, err := room.Freeze()
	if err != nil {
		b.Fatal(err)
	}
	r, err := p.New(model, 37, p.ResponsiveCouncil)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("rules", func(b *testing.B) {
		for b.Loop() {
			offer, err := r.Propose(0)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := r.Agree(offer, offer.Counter()); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("two-swarms", func(b *testing.B) {
		pair, err := New(b.Context(), b.TempDir())
		if err != nil {
			b.Fatal(err)
		}
		defer pair.Close()
		for b.Loop() {
			if _, err := pair.Discuss(b.Context(), r, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
}
