// Package link carries Memoria turns on a signed Fari v1 stream over a
// local-only Comlink call. Use private pipes to bootstrap a trusted child.
// Only public endpoint pins, the socket location and readiness cross them.
package link

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"

	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/fari/wire/comlink"
	"github.com/WillBeebe/fari/wire/stream"
	"github.com/WillBeebe/nexum/v3/nex"
)

var errOrder = errors.New("memread: invalid signed turn")

// MaxTokens limits one logical message, including a multipart grant.
const MaxTokens = 1 << 20

// A fragment occupies one signed turn. Each nonfinal fragment must be
// full and elicits a signed request for the next fragment. This bounds
// in-flight data while retaining Fari's alternating question/reply rules.
const (
	final   uint16 = 1
	more    uint16 = 2
	next    uint16 = 3
	payload        = stream.MaxTokensV1 - 1
)

// Conn represents one private call. The reader sends its grant first. The
// two participants must then alternate. Retire the call after any error.
type Conn struct {
	dir       string // Owned only by the dialer.
	phone     *endpoint.Phone
	author    nex.Identity
	ep        *comlink.Endpoint
	events    chan endpoint.Event
	inbox     chan stream.Frame
	done      context.Context
	stop      context.CancelCauseFunc
	closeOnce sync.Once
	closeErr  error

	mu      sync.Mutex
	sending bool
	seq     int
	last    string
}

func (c *Conn) notify(ev endpoint.Event) {
	switch ev.Type {
	case "ring", "answer":
		select {
		case c.events <- ev:
		default:
			c.stop(errOrder)
		}
	case "closed", "disconnected", "hangup":
		c.stop(io.EOF)
	default:
		c.stop(errOrder)
	}
}

func (c *Conn) bind(call string, local, peer offer) error {
	a, b := local.Author, peer.Author
	if c.sending {
		a, b = b, a
	}
	s, err := stream.NewV1(call, nex.Hash(protocol), a, b)
	if err != nil {
		return err
	}
	c.phone.EnableBinaryDataChannel(call, true)
	c.ep, err = comlink.Bind(s, c.phone, peer.Phone.Owner, peer.Author)
	if err != nil {
		return err
	}
	// The reader can only receive even numbered requests. Check this in
	// the handler as well as at consumption time so unsolicited messages
	// cannot advance the transcript while we prepare the next turn.
	reader := c.sending
	handler := c.ep.Handler(func(f stream.Frame) {
		if (f.Seq%2 == 0) != reader || f.Kind != kind(f.Seq) || len(f.Tokens) == 0 {
			c.stop(errOrder)
			return
		}
		select {
		case c.inbox <- f:
		default:
			c.stop(errOrder)
		}
	})
	c.phone.HandleData(s.Prefix(), func(id string, sender nex.Public, data []byte) (string, error) {
		event, err := handler(id, sender, data)
		if err != nil {
			c.stop(errOrder)
		}
		return event, err
	})
	return nil
}

func kind(seq int) string {
	if seq == 1 {
		return "say"
	}
	if seq%2 == 0 {
		return "which"
	}
	return "clarify"
}

// Send transmits one nonempty message of at most MaxTokens. For messages
// spanning frames, Send waits for the peer's Receive to request each
// continuation. Success alone does not prove application acceptance.
func (c *Conn) Send(ctx context.Context, words []uint16) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(words) == 0 || len(words) > MaxTokens {
		c.stop(errOrder)
		return errOrder
	}
	for len(words) > payload {
		if err := c.send(ctx, append([]uint16{more}, words[:payload]...)); err != nil {
			return err
		}
		request, err := c.receive(ctx)
		if err != nil {
			return c.interrupted(err)
		}
		if len(request) != 1 || request[0] != next {
			c.stop(errOrder)
			return errOrder
		}
		words = words[payload:]
	}
	return c.send(ctx, append([]uint16{final}, words...))
}

func (c *Conn) interrupted(err error) error {
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	c.stop(err)
	return err
}

func (c *Conn) send(ctx context.Context, words []uint16) error {
	if err := context.Cause(c.done); err != nil {
		return err
	}
	if !c.sending || len(words) == 0 || len(words) > stream.MaxTokensV1 {
		c.stop(errOrder)
		return errOrder
	}
	f, err := c.ep.Send(ctx, c.author, kind(c.seq+1), words, c.last)
	if err != nil {
		c.stop(err)
		return err
	}
	if f.Seq != c.seq+1 {
		c.stop(errOrder)
		return errOrder
	}
	c.seq, c.last, c.sending = f.Seq, f.ID, false
	return nil
}

// Receive returns the next complete verified peer message. EOF signals peer closure,
// which the caller must distinguish from a signed end-of-session response.
func (c *Conn) Receive(ctx context.Context) ([]uint16, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []uint16
	for {
		frame, err := c.receive(ctx)
		if err != nil {
			if len(out) != 0 {
				err = c.interrupted(err)
			}
			return nil, err
		}
		if len(frame) < 2 || len(frame)-1 > MaxTokens-len(out) {
			return nil, c.interrupted(errOrder)
		}
		switch frame[0] {
		case final:
			if out == nil {
				return frame[1:], nil
			}
			return append(out, frame[1:]...), nil
		case more:
			if len(frame) != stream.MaxTokensV1 || len(out)+payload >= MaxTokens {
				return nil, c.interrupted(errOrder)
			}
			out = append(out, frame[1:]...)
			if err := c.send(ctx, []uint16{next}); err != nil {
				return nil, c.interrupted(err)
			}
		default:
			return nil, c.interrupted(errOrder)
		}
	}
}

func (c *Conn) receive(ctx context.Context) ([]uint16, error) {
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	if c.sending {
		c.stop(errOrder)
		return nil, errOrder
	}
	var f stream.Frame
	select {
	case f = <-c.inbox:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	case <-c.done.Done():
		// Local delivery can finish just before the peer closes.
		select {
		case f = <-c.inbox:
		default:
			return nil, context.Cause(c.done)
		}
	}
	if err := context.Cause(c.done); err != nil && err != io.EOF {
		return nil, err
	}
	if f.Seq != c.seq+1 || f.ReplyTo != c.last {
		c.stop(errOrder)
		return nil, errOrder
	}
	c.seq, c.last, c.sending = f.Seq, f.ID, true
	return f.Tokens, nil
}

// Close interrupts pending reads and releases the private local endpoint.
func (c *Conn) Close() error {
	c.closeOnce.Do(func() {
		c.stop(io.ErrClosedPipe)
		if c.phone != nil {
			c.phone.Close()
		}
		if c.dir != "" {
			c.closeErr = os.RemoveAll(c.dir)
		}
	})
	return c.closeErr
}
