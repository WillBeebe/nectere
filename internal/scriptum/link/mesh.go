//go:build !google3

// Package link carries opaque Scriptum batches over Comlink. Delivery only
// authenticates a phone. The recipient still verifies the signed edit history.
package link

import (
	"bytes"
	"context"
	"fmt"
	"sync"

	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/nexum/v3/circuit"
)

// Available reports whether the build includes the in-memory Comlink handset.
const Available = true

const nodes = 3

// Mesh is an in-process phone loopback for 2 or 3 endpoints. The only thing
// passed between two endpoints of a call is a batch of signed, encrypted
// Comlink packets.
type Mesh struct {
	mu     sync.Mutex
	count  int
	phones [nodes]circuit.Identity
	pins   [nodes]circuit.Credential
	ends   [nodes][nodes]linkEndpoint
}

type linkEndpoint struct {
	state  circuit.State
	key    []byte
	prefix string
}

// New creates isolated, disposable credentials and one bidirectional call
// per pair for three endpoints. No exchange, sockets, files, or existing phone
// profiles are used.
func New() (*Mesh, error) {
	return newMesh(nodes, Prefix)
}

// NewWithCount creates a disposable loopback mesh for 2 or 3 endpoints.
func NewWithCount(n int) (*Mesh, error) {
	if n < 2 || n > nodes {
		return nil, circuit.ErrInvalid
	}
	return newMesh(n, Prefix)
}

// NewPair creates a dedicated two-party conversation on the same encrypted
// Comlink transport. Its call ID pins the application-level transcript.
func NewPair(prefix string) (*Mesh, string, error) {
	if len(prefix) == 0 || len(prefix) > 128 {
		return nil, "", circuit.ErrInvalid
	}
	m, err := newMesh(2, prefix)
	if err != nil {
		return nil, "", err
	}
	return m, m.ends[0][1].state.ID, nil
}

func newMesh(n int, prefix string) (*Mesh, error) {
	issuer, err := circuit.NewIdentity()
	if err != nil {
		return nil, err
	}
	defer clear(issuer.Signing)
	defer clear(issuer.Encryption)
	m := &Mesh{count: n}
	for i := range n {
		id, err := circuit.NewIdentity()
		if err != nil {
			m.Close()
			return nil, err
		}
		m.phones[i] = id
		pub, err := id.Public()
		if err != nil {
			m.Close()
			return nil, err
		}
		m.pins[i], err = circuit.Mint(issuer, fmt.Sprintf("scriptum%0120d", i), pub)
		if err != nil {
			m.Close()
			return nil, err
		}
		for j := range i {
			m.ends[i][j].prefix, m.ends[j][i].prefix = prefix, prefix
			if err := m.connect(j, i); err != nil {
				m.Close()
				return nil, err
			}
		}
	}
	return m, nil
}

func (m *Mesh) connect(i, j int) error {
	a, b := m.pins[i], m.pins[j]
	x, err := circuit.Ephemeral()
	if err != nil {
		return err
	}
	y, err := circuit.Ephemeral()
	if err != nil {
		return err
	}
	dial := circuit.Packet{Kind: "comlink.circuit", Type: "dial", Seq: 1, Call: circuit.RandomID(),
		Epoch: circuit.RandomID(), From: a.Number, To: b.Number, Key: x.PublicKey().Bytes()}
	dial.Sign(m.phones[i])
	ring, err := circuit.Open(a, b, dial)
	if err != nil {
		return err
	}
	answer := circuit.Packet{Kind: dial.Kind, Type: "answer", Seq: 1, Call: dial.Call, Epoch: dial.Epoch,
		From: b.Number, To: a.Number, Previous: ring.Head, Key: y.PublicKey().Bytes()}
	answer.Sign(m.phones[j])
	left, right := &m.ends[i][j], &m.ends[j][i]
	left.state, err = circuit.Apply(ring, answer)
	if err != nil {
		return err
	}
	right.state, err = circuit.Apply(ring, answer)
	if err != nil {
		return err
	}
	left.key, err = circuit.Key(x, answer.Key, left.state)
	if err != nil {
		return err
	}
	right.key, err = circuit.Key(y, dial.Key, right.state)
	return err
}

// Send returns a detached copy reassembled at the receiving phone. Both
// sequence counters advance together, only after the entire batch verifies.
func (m *Mesh) Send(ctx context.Context, from, to int, payload []byte) ([]byte, error) {
	n := m.count
	if n == 0 {
		n = nodes
	}
	if from < 0 || from >= n || to < 0 || to >= n || from == to {
		return nil, circuit.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	tx, rx := m.ends[from][to], m.ends[to][from]
	if tx.key == nil {
		return nil, endpoint.ErrDataChannelClosed
	}
	packets, err := tx.seal(ctx, m.phones[from], m.pins[from].Number, m.pins[to].Number, payload)
	if err != nil {
		return nil, err
	}
	data, err := rx.open(ctx, m.pins[from], packets)
	if err != nil {
		return nil, err
	}
	m.ends[from][to], m.ends[to][from] = tx, rx
	return data, nil
}

func (m *Mesh) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range nodes {
		clear(m.phones[i].Signing)
		clear(m.phones[i].Encryption)
		m.phones[i] = circuit.Identity{}
		for j := range nodes {
			clear(m.ends[i][j].key)
			m.ends[i][j] = linkEndpoint{}
		}
	}
	return nil
}

var limits = endpoint.DataChannelOptions{
	MaxMessageBytes: maxBatch + 128, MaxInFlightBytes: maxBatch + 128, MaxConcurrentTransfers: 1,
}

func (e *linkEndpoint) seal(ctx context.Context, id circuit.Identity, from, to string, payload []byte) ([]circuit.Packet, error) {
	if len(payload) == 0 || len(payload) > maxBatch {
		return nil, endpoint.ErrInvalidDataFrame
	}
	data := append([]byte(e.prefix), payload...)
	frames, err := endpoint.SplitDataChannelV2(endpoint.NewDataChannelTransferID(), data, limits)
	clear(data)
	if err != nil {
		return nil, err
	}
	out := make([]circuit.Packet, len(frames))
	state := e.state
	for i, frame := range frames {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p := circuit.Packet{Kind: "comlink.circuit", Type: "agree", Call: state.ID, Epoch: state.Dial.Epoch,
			From: from, To: to, Previous: state.Head, Seq: state.Sequences[from] + 1}
		if err := circuit.Seal(e.key, frame, &p, id); err != nil {
			return nil, err
		}
		clear(frame)
		state, err = circuit.Apply(state, p)
		if err != nil {
			return nil, err
		}
		out[i] = p
	}
	e.state = state
	return out, nil
}

func (e *linkEndpoint) open(ctx context.Context, peer circuit.Credential, packets []circuit.Packet) ([]byte, error) {
	buf := endpoint.NewDataChannelReassembler(limits)
	defer buf.Clear()
	state := e.state
	for i, p := range packets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if p.From != peer.Number || p.Type != "agree" {
			return nil, circuit.ErrInvalid
		}
		next, err := circuit.Apply(state, p)
		if err != nil {
			return nil, err
		}
		plain, err := circuit.Unseal(e.key, p, peer.Owner)
		if err != nil {
			return nil, err
		}
		frame, err := endpoint.DecodeDataFrame(plain)
		if err != nil || int(frame.Seq) != i || int(frame.Total) != len(packets) {
			return nil, endpoint.ErrInvalidDataFrame
		}
		part, err := buf.Feed(frame)
		clear(plain)
		if err != nil {
			return nil, err
		}
		state = next
		if part.Complete {
			payload, ok := bytes.CutPrefix(part.Message, []byte(e.prefix))
			if !ok || len(payload) == 0 || len(payload) > maxBatch {
				return nil, endpoint.ErrInvalidDataFrame
			}
			e.state = state
			return payload, nil
		}
	}
	return nil, endpoint.ErrInvalidDataFrame
}
