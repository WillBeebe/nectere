package fari

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"

	"github.com/WillBeebe/fari/wire/stream"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Transport carries signed Fari v1 frames between two bound endpoints.
type Transport interface {
	Stream() *stream.Stream
	LocalAuthor() nex.Public
	PeerAuthor() nex.Public
	LocalRoleLabel() string
	SendFrame(ctx context.Context, kind string, tokens []uint16, replyTo string) (stream.Frame, int, error)
	RecvFrame(ctx context.Context) (stream.Frame, int, error)
	Close() error
}

// Direction identifies the sending direction in a virtual StreamEndpoint hook.
type Direction uint8

const (
	DirInitiatorToResponder Direction = 1
	DirResponderToInitiator Direction = 2
)

// PacketHook intercepts raw signed Fari envelopes in a virtual StreamEndpoint pair.
// Returning an error aborts delivery with that error; returning nil, nil silently drops
// the frame in flight (simulating packet loss without immediate sender error); returning
// modified bytes delivers those bytes to the peer.
type PacketHook func(ctx context.Context, dir Direction, raw []byte) ([]byte, error)

type rawPacket struct {
	raw []byte
}

// StreamEndpoint is an in-process virtual/harness Transport backed by a real
// cryptographic fari/wire/stream.Stream for deterministic drills and fault injection.
type StreamEndpoint struct {
	stream   *stream.Stream
	author   nex.Identity
	localPub nex.Public
	peerPub  nex.Public
	roleLbl  string
	dir      Direction

	inbox chan rawPacket
	tx    func(ctx context.Context, raw []byte) error
	peer  *StreamEndpoint

	hookMu sync.RWMutex
	hook   PacketHook

	done      context.Context
	stop      context.CancelCauseFunc
	closeOnce sync.Once
}

// VirtualOption configures NewVirtualPair.
type VirtualOption func(*virtualConfig)

type virtualConfig struct {
	protocol string
	hasKeys  bool
	keyA     nex.Identity
	keyB     nex.Identity
	hook     PacketHook
	bufSize  int
}

// WithVirtualIdentities pins explicit Nexum author identities for initiator (a)
// and responder (b) in NewVirtualPair.
func WithVirtualIdentities(a, b nex.Identity) VirtualOption {
	return func(c *virtualConfig) {
		c.hasKeys = true
		c.keyA = a
		c.keyB = b
	}
}

// WithVirtualProtocol overrides the bundle protocol string passed to stream.NewV1
// (intended for deterministic cross-protocol rejection drills).
func WithVirtualProtocol(protocol string) VirtualOption {
	return func(c *virtualConfig) {
		c.protocol = protocol
	}
}

// WithVirtualHook installs a PacketHook on the virtual pair.
func WithVirtualHook(hook PacketHook) VirtualOption {
	return func(c *virtualConfig) {
		c.hook = hook
	}
}

// WithVirtualBuffer sets the per-endpoint inbound buffer capacity.
func WithVirtualBuffer(n int) VirtualOption {
	return func(c *virtualConfig) {
		if n > 0 {
			c.bufSize = n
		}
	}
}

// NewVirtualPair creates a paired initiator/responder StreamEndpoint pair pinned to
// stream.NewV1(callID, nex.Hash(Protocol), pubA, pubB) over an in-memory relay.
func NewVirtualPair(callID string, opts ...VirtualOption) (*StreamEndpoint, *StreamEndpoint, error) {
	cfg := virtualConfig{
		protocol: Protocol,
		bufSize:  64,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if !cfg.hasKeys {
		var err error
		cfg.keyA, err = nex.NewIdentity()
		if err != nil {
			return nil, nil, err
		}
		cfg.keyB, err = nex.NewIdentity()
		if err != nil {
			return nil, nil, err
		}
	}
	pubA, err := cfg.keyA.Public()
	if err != nil {
		return nil, nil, err
	}
	pubB, err := cfg.keyB.Public()
	if err != nil {
		return nil, nil, err
	}
	bundle := nex.Hash(cfg.protocol)
	sa, err := stream.NewV1(callID, bundle, pubA, pubB)
	if err != nil {
		return nil, nil, err
	}
	sb, err := stream.NewV1(callID, bundle, pubA, pubB)
	if err != nil {
		return nil, nil, err
	}

	epA := &StreamEndpoint{
		stream:   sa,
		author:   cfg.keyA,
		localPub: pubA,
		peerPub:  pubB,
		roleLbl:  "a",
		dir:      DirInitiatorToResponder,
		inbox:    make(chan rawPacket, cfg.bufSize),
		hook:     cfg.hook,
	}
	epA.done, epA.stop = context.WithCancelCause(context.Background())

	epB := &StreamEndpoint{
		stream:   sb,
		author:   cfg.keyB,
		localPub: pubB,
		peerPub:  pubA,
		roleLbl:  "b",
		dir:      DirResponderToInitiator,
		inbox:    make(chan rawPacket, cfg.bufSize),
		hook:     cfg.hook,
	}
	epB.done, epB.stop = context.WithCancelCause(context.Background())

	deliver := func(src, dst *StreamEndpoint) func(context.Context, []byte) error {
		return func(ctx context.Context, raw []byte) error {
			src.hookMu.RLock()
			hook := src.hook
			src.hookMu.RUnlock()
			payload := slices.Clone(raw)
			if hook != nil {
				var err error
				payload, err = hook(ctx, src.dir, payload)
				if err != nil {
					return err
				}
				if payload == nil {
					// Simulated silent frame drop in transit.
					return nil
				}
			}
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-src.done.Done():
				return context.Cause(src.done)
			case <-dst.done.Done():
				return io.ErrClosedPipe
			case dst.inbox <- rawPacket{raw: payload}:
				return nil
			}
		}
	}
	epA.tx = deliver(epA, epB)
	epB.tx = deliver(epB, epA)
	epA.peer = epB
	epB.peer = epA
	return epA, epB, nil
}

// NewStreamEndpoint constructs a standalone virtual StreamEndpoint around an
// existing stream.Stream and custom raw packet send callback.
func NewStreamEndpoint(s *stream.Stream, author nex.Identity, peerAuthor nex.Public, sendFn func(context.Context, []byte) error) (*StreamEndpoint, error) {
	if s == nil || peerAuthor.Validate() != nil || sendFn == nil {
		return nil, ErrInvalidFrame
	}
	localPub, err := author.Public()
	if err != nil {
		return nil, err
	}
	a, b := s.Authors()
	var roleLbl string
	switch localPub.ID() {
	case a:
		if peerAuthor.ID() != b {
			return nil, ErrAuthorMismatch
		}
		roleLbl = "a"
	case b:
		if peerAuthor.ID() != a {
			return nil, ErrAuthorMismatch
		}
		roleLbl = "b"
	default:
		return nil, ErrAuthorMismatch
	}
	ep := &StreamEndpoint{
		stream:   s,
		author:   author,
		localPub: localPub,
		peerPub:  peerAuthor,
		roleLbl:  roleLbl,
		dir:      DirInitiatorToResponder,
		inbox:    make(chan rawPacket, 64),
		tx:       sendFn,
	}
	ep.done, ep.stop = context.WithCancelCause(context.Background())
	return ep, nil
}

func (e *StreamEndpoint) Stream() *stream.Stream { return e.stream }
func (e *StreamEndpoint) LocalAuthor() nex.Public {
	return e.localPub
}
func (e *StreamEndpoint) PeerAuthor() nex.Public {
	return e.peerPub
}
func (e *StreamEndpoint) LocalRoleLabel() string { return e.roleLbl }

// SetHook atomically updates the fault-injection PacketHook on e.
func (e *StreamEndpoint) SetHook(hook PacketHook) {
	e.hookMu.Lock()
	e.hook = hook
	e.hookMu.Unlock()
}

// SendFrame signs one Fari frame and delivers it over the virtual relay.
func (e *StreamEndpoint) SendFrame(ctx context.Context, kind string, tokens []uint16, replyTo string) (stream.Frame, int, error) {
	if err := context.Cause(ctx); err != nil {
		return stream.Frame{}, 0, err
	}
	if err := context.Cause(e.done); err != nil {
		return stream.Frame{}, 0, err
	}
	raw, frame, err := e.stream.SignAs(e.localPub.ID(), e.author, kind, tokens, replyTo)
	if err != nil {
		return stream.Frame{}, 0, err
	}
	if err := e.tx(ctx, raw); err != nil {
		return frame, len(raw), err
	}
	return frame, len(raw), nil
}

// RecvFrame waits for and verifies the next signed Fari frame from the peer.
func (e *StreamEndpoint) RecvFrame(ctx context.Context) (stream.Frame, int, error) {
	if err := context.Cause(ctx); err != nil {
		return stream.Frame{}, 0, err
	}
	var pkt rawPacket
	select {
	case pkt = <-e.inbox:
	case <-ctx.Done():
		return stream.Frame{}, 0, context.Cause(ctx)
	case <-e.done.Done():
		select {
		case pkt = <-e.inbox:
		default:
			return stream.Frame{}, 0, context.Cause(e.done)
		}
	}
	if err := context.Cause(e.done); err != nil && !errors.Is(err, io.EOF) {
		return stream.Frame{}, 0, err
	}
	frame, err := e.stream.Open(e.peerPub.ID(), pkt.raw)
	if err != nil {
		return stream.Frame{}, len(pkt.raw), err
	}
	return frame, len(pkt.raw), nil
}

// InjectRaw inserts raw wire envelope bytes directly into this endpoint's inbox
// for deterministic cross-protocol, replay, or tamper drills.
func (e *StreamEndpoint) InjectRaw(ctx context.Context, raw []byte) error {
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-e.done.Done():
		return context.Cause(e.done)
	case e.inbox <- rawPacket{raw: slices.Clone(raw)}:
		return nil
	}
}

// SimulateDisconnect cancels the endpoint with cause (default io.EOF) to model
// transport closure independently of any signed acknowledgement.
func (e *StreamEndpoint) SimulateDisconnect(cause error) {
	if cause == nil {
		cause = io.EOF
	}
	e.closeOnce.Do(func() {
		e.stop(cause)
	})
}

// Close closes the virtual endpoint and signals EOF to a paired virtual peer.
func (e *StreamEndpoint) Close() error {
	closedHere := false
	e.closeOnce.Do(func() {
		e.stop(io.ErrClosedPipe)
		closedHere = true
	})
	if closedHere && e.peer != nil {
		e.peer.SimulateDisconnect(io.EOF)
	}
	return nil
}
