// Command consilium runs a deterministic routing exercise in two Nectere
// swarms. Its short scripted fixture tests delivery, not statistical efficacy.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	_ "modernc.org/sqlite"
	"os"

	n "github.com/WillBeebe/memoria/neighborhood"
	p "github.com/WillBeebe/memoria/neighborhood/partners"
	"github.com/WillBeebe/nectere/v2/internal/consilium"
)

type turn struct {
	Tick                uint64
	Proposed, Selected  int
	Challenged, Changed bool
}
type report struct {
	Windows, Questions, Turns, Changes, Matches, SoloMatches int
	Trace                                                    []turn
}

// Pick three legal peers from a separate, empty reader so the exercise is
// short. This intentionally favors the fixture's seeded discovery order.
func fixture(m *n.Model) ([3]int, error) {
	var ids [3]int
	r, err := p.New(m, 37, p.Never)
	if err != nil {
		return ids, err
	}
	var late [n.Leaves]uint8
	late[0] = n.Nodes
	for i := range ids {
		ids[i] = int(r.Routes()[0])
		if _, err := r.Practice(uint64(i+1), late[:], nil); err != nil {
			return ids, err
		}
	}
	return ids, nil
}

func fixtureModel() (*n.Model, error) {
	room := n.NewRoom()
	for i := range room.Counts {
		room.Counts[i][0][1] = 200
		room.Counts[i][1][6] = 200
	}
	return room.Freeze()
}

func exercise(ctx context.Context, dir string) (out report, err error) {
	model, err := fixtureModel()
	if err != nil {
		return out, err
	}
	ids, err := fixture(model)
	if err != nil {
		return out, err
	}
	pair, err := consilium.New(ctx, dir)
	if err != nil {
		return out, err
	}
	defer func() { err = errors.Join(err, pair.Close()) }()
	council, err := p.New(model, 37, p.ResponsiveCouncil)
	if err != nil {
		return out, err
	}
	solo, err := p.New(model, 37, p.Responsive)
	if err != nil {
		return out, err
	}
	// Only group zero is deliberated on the boards. Both readers still
	// process complete windows and see only their own chosen peer's reply.
	for _, state := range []int{0, 1, 0, 1, 2, 1} {
		for range 20 {
			if err := ctx.Err(); err != nil {
				return out, err
			}
			tick := council.Last() + 1
			c, err := council.Next(0)
			if err != nil {
				return out, err
			}
			if c.Confidence == 0 {
				d, err := pair.Discuss(ctx, council, 0)
				if err != nil {
					return out, err
				}
				proposed := d.Offer.Standard
				if !d.Offer.Open {
					proposed = d.Offer.Discovery
				}
				if d.Peer != proposed {
					out.Changes++
				}
				out.Trace = append(out.Trace, turn{tick, proposed, d.Peer, d.Reply.Challenge, d.Peer != proposed})
				out.Turns++
			}
			// Resolve only after both plans are known. No training signal for
			// the rejected alternative, even when the adviser changes the plan.
			chosen := int(council.Routes()[0])
			alone := int(solo.Routes()[0])
			target := ids[state]
			var late [n.Leaves]uint8
			late[0], late[target*n.Branch] = n.Nodes, n.Nodes
			x, err := council.Practice(tick, late[:], nil)
			if err != nil {
				return out, err
			}
			y, err := solo.Practice(tick, late[:], nil)
			if err != nil {
				return out, err
			}
			if x.PeerQuestions != 2 || y.PeerQuestions != 2 {
				return out, fmt.Errorf("unmatched budget at %d", tick)
			}
			if chosen == target {
				out.Matches++
			}
			if alone == target {
				out.SoloMatches++
			}
			out.Questions++
			out.Windows++
		}
	}
	return out, nil
}
func run() error {
	dir, err := os.MkdirTemp("", "consilium-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	var out any
	switch {
	case len(os.Args) == 1:
		out, err = exercise(context.Background(), dir)
	case len(os.Args) == 2 && os.Args[1] == "-invite":
		out, err = compare(context.Background(), dir)
	default:
		return errors.New("usage: consilium [-invite]")
	}
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
