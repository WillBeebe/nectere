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

func TestGateOnlyContactsAnInvitedSpecialist(t *testing.T) {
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
	m, err := room.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	r, err := p.New(m, 37, p.ConfirmedCouncil)
	if err != nil {
		t.Fatal(err)
	}
	// An unavailable transport is irrelevant to solo decisions. The first
	// invitation must stop rather than issue an unreviewed recommendation.
	if err := pair.wire.Close(); err != nil {
		t.Fatal(err)
	}
	for tick := uint64(1); tick <= 100; tick++ {
		d, before, err := r.Advice(0)
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = pair.Choose(ctx, r, 0)
		if d.Consult {
			_, after, e := r.Advice(0)
			if err == nil || e != nil || after != before || r.Last() != tick-1 || pair.turn != 1 {
				t.Fatal("unconfirmed decision advanced the stream")
			}
			return
		}
		if err != nil || pair.turn != 0 {
			t.Fatal("consulted during solo selection", tick, err)
		}
		peer := 16
		if tick > 20 && tick <= 40 || tick > 60 && tick <= 80 {
			peer = 84
		}
		var late [n.Leaves]uint8
		late[0], late[peer*n.Branch] = n.Nodes, n.Nodes
		if _, err := r.Practice(tick, late[:], nil); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("expected a real consultation")
}
