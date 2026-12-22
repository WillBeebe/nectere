// Package consilium connects two local Nectere swarms to one Memoria
// reader. One turn is serialized by the owner of the practice stream.
package consilium

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/WillBeebe/memoria/neighborhood/partners"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type endpoint struct{ id, owner string }

// Pair owns two coordinator-only graphs in a dedicated manager. Neither
// coordinator launches a model, opens a socket or receives observation data.
type Pair struct {
	manager *swarm.Manager
	ends    [2]endpoint
	wire    *link.Mesh
	turn    uint64
}

func New(ctx context.Context, dir string) (*Pair, error) {
	wire, call, err := link.NewPair("nectere/consilium/v1\n")
	if err != nil {
		return nil, err
	}
	m, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		wire.Close()
		return nil, err
	}
	p := &Pair{manager: m, wire: wire}
	for i, role := range []string{"Memory", "Discovery"} {
		owner := fmt.Sprintf("consilium-%s-%d", call, i)
		snap, err := m.InitSwarm(ctx, swarm.InitSwarmRequest{
			CoordinatorConvID: owner, Title: "Consilium " + role,
			GoalPurpose: []string{"Recommend a familiar peer and consider a counterproposal.", "Challenge stale relationships and propose a discovery."}[i],
			ReadOnly:    true, AnnealingMode: "off",
		})
		if err != nil {
			p.Close()
			return nil, err
		}
		p.ends[i] = endpoint{snap.SwarmID, owner}
	}
	if p.ends[0].id == p.ends[1].id {
		p.Close()
		return nil, errors.New("consilium: merged swarms")
	}
	return p, nil
}

func (p *Pair) Close() error {
	if p.manager == nil {
		return nil
	}
	var err error
	for _, e := range p.ends {
		if e.id == "" {
			continue
		}
		_, finish := p.manager.FinishSwarm(e.id, e.owner, swarm.SwarmStatusCompleted)
		err = errors.Join(err, finish)
	}
	p.manager.Close()
	p.manager = nil
	return errors.Join(err, p.wire.Close())
}

// A board post goes through Nectere's local Fari coordination path. A
// separate in-memory Comlink call relays the accepted bytes to the other
// strategist. Every response is bound to the exact offer and current turn.
type message[T comparable] struct {
	From, To string
	Turn     uint64
	Body     T
}

func send[T comparable](ctx context.Context, p *Pair, from int, body T) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	a, b := p.ends[from], p.ends[1-from]
	want := message[T]{a.id, b.id, p.turn, body}
	raw, err := json.Marshal(want)
	if err != nil {
		return zero, err
	}
	post, err := p.manager.PostBoard(swarm.PostBoardRequest{SwarmID: a.id, CallerConvID: a.owner, Text: string(raw), Silent: true, ThreadID: "consilium"})
	if err != nil {
		return zero, err
	}
	if post == nil || post.Author != swarm.RoleCoordinator || post.Meta["fari_root"] == "" || post.Text != string(raw) {
		return zero, errors.New("consilium: unconfirmed board operation")
	}
	packet, err := p.wire.Send(ctx, from, 1-from, []byte(post.Text))
	if err != nil {
		return zero, err
	}
	var got message[T]
	if err := json.Unmarshal(packet, &got); err != nil || got != want {
		return zero, errors.New("consilium: mismatched message")
	}
	return got.Body, nil
}

type Decision struct {
	Offer partners.Proposal
	Reply partners.Response
	Peer  int
}

// Discuss never advances the room. Only the caller can submit a complete
// practice window after a successful exchange.
func (p *Pair) Discuss(ctx context.Context, r *partners.Reader, group int) (Decision, error) {
	if p.manager == nil || r == nil {
		return Decision{}, errors.New("consilium: inactive pair or missing reader")
	}
	offer, err := r.Propose(group)
	if err != nil {
		return Decision{}, err
	}
	p.turn++
	received, err := send(ctx, p, 0, offer)
	if err != nil {
		return Decision{}, err
	}
	response, err := send(ctx, p, 1, struct {
		Offer partners.Proposal
		Reply partners.Response
	}{received, received.Counter()})
	if err != nil {
		return Decision{}, err
	}
	peer, err := r.Agree(response.Offer, response.Reply)
	if err != nil {
		return Decision{}, err
	}
	if int(r.Routes()[group]) != peer {
		return Decision{}, errors.New("consilium: unbound question")
	}
	return Decision{offer, response.Reply, peer}, nil
}

// Choose uses one reader's evidence before the current observation is
// available. Cached and solo choices never post to the boards. A requested
// exchange must succeed before the caller can act on its result.
func (p *Pair) Choose(ctx context.Context, r *partners.Reader, group int) (int, partners.Invitation, error) {
	if err := ctx.Err(); err != nil {
		return 0, partners.Invitation{}, err
	}
	if p == nil || p.manager == nil || r == nil {
		return 0, partners.Invitation{}, errors.New("consilium: inactive pair or missing reader")
	}
	plan, _, err := r.Advice(group)
	if err != nil {
		return 0, partners.Invitation{}, err
	}
	if plan.Consult {
		d, err := p.Discuss(ctx, r, group)
		return d.Peer, plan, err
	}
	choice, err := r.Next(group)
	return choice.Peer, plan, err
}
