// Package caption runs the opt-in Fari 5 program at the answering endpoint
// of a Comlink circuit. Only the generated program decides the answer.
package caption

import (
	"crypto/ecdh"
	"sync"

	"github.com/WillBeebe/fari/wire/fari4/media"
	rt "github.com/WillBeebe/fari/wire/fari5/runtime"
	"github.com/WillBeebe/nectere/v2/internal/conversation/answered"
	"github.com/WillBeebe/nexum/v3/circuit"
)

type Producer = answered.Producer

// Call serializes this endpoint's receive state and the two watermarks.
// Copies share ownership. The caller sends one 20 ms frame per packet.
type Call struct{ *receiver }

type receiver struct {
	mu       sync.Mutex
	link     *answered.Receiver
	producer Producer
	session  *rt.Session
	audio    bool
	captions uint64
}

// Answered takes ownership of the callee's circuit state. Key verifies
// both signed handshake packets and that this endpoint answered the call.
func Answered(state circuit.State, callee *ecdh.PrivateKey) (*Call, Producer, error) {
	link, err := answered.Accept(state, callee)
	if err != nil {
		return nil, Producer{}, err
	}
	c := &Call{&receiver{link: link}}
	p, err := c.begin()
	if err != nil {
		link.Close()
		return nil, Producer{}, err
	}
	return c, p, nil
}

const rate, samples, durationMS = answered.Rate, answered.Samples, answered.DurationMS

func (c *Call) begin() (Producer, error) {
	p, err := c.link.Begin()
	if err != nil {
		return Producer{}, err
	}
	s, err := Open(rt.Binding{
		Scope: p.Track.Room, Epoch: p.Epoch, Audience: "reader",
		Clock: media.Clock{ID: "pts", Num: 1, Den: 1000}, Interval: media.Interval{End: durationMS},
		Sources: map[string]media.Track{
			"comlink": {Kind: media.Audio, Clock: media.Clock{ID: "pcm", Num: 1, Den: rate}, Mapping: &media.Mapping{}},
			"prompt":  {Kind: media.Text},
		},
	})
	if err != nil {
		return Producer{}, err
	}
	c.session, c.producer = s, p
	c.audio, c.captions = false, 0
	return p, nil
}

func (c *Call) check(p Producer) error {
	if c.session == nil {
		return media.ErrClosed
	}
	if p != c.producer {
		return media.ErrEpoch
	}
	return nil
}

// Restart retires the old window and rotates both identities. Circuit
// sequence numbers keep advancing across a producer restart.
func (c *Call) Restart(p Producer) (Producer, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.check(p); err != nil {
		return Producer{}, err
	}
	if _, err := c.session.Cancel(); err != nil {
		c.retire()
		return Producer{}, err
	}
	next, err := c.begin()
	if err != nil {
		c.retire()
	}
	return next, err
}

// Audio accepts ordered circuit packets. OpenFrames authenticates the
// envelope and sender. Publish checks the negotiated stream and replays.
func (c *Call) Audio(packet circuit.Packet) (rt.Reply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.session == nil {
		return rt.Reply{}, media.ErrClosed
	}
	m, err := c.link.Audio(packet, 1)
	if err != nil {
		return rt.Reply{}, err
	}
	reply, err := c.session.Observe("speech", m)
	c.audio = err == nil
	return reply, err
}

// Caption is the local prompt producer. Its delivery sequence is distinct
// from the author's revision, so a correction may arrive before its draft.
func (c *Call) Caption(p Producer, span media.Interval, revision uint64, text string, partial bool) (rt.Reply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.check(p); err != nil {
		return rt.Reply{}, err
	}
	if span != (media.Interval{End: durationMS}) {
		return rt.Reply{}, media.ErrOutside
	}
	reply, err := c.session.Observe("caption", media.Measurement{
		Epoch: p.Epoch, Seq: c.captions + 1, Ref: "prompt", Interval: span,
		Text: &media.TextInfo{UTF8: text, Revision: revision, Partial: partial},
	})
	if err == nil {
		c.captions++
	}
	return reply, err
}

func (c *Call) retire() {
	c.link.Close()
	c.link, c.session = nil, nil
}

func (c *Call) Cancel(p Producer) (rt.Reply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.check(p); err != nil {
		return rt.Reply{}, err
	}
	defer c.retire()
	return c.session.Cancel()
}

// Finish certifies both producers are done. Missing data becomes an
// explicit gap before either watermark advances. No graph effects run.
func (c *Call) Finish(p Producer) (rt.Reply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.check(p); err != nil {
		return rt.Reply{}, err
	}
	defer c.retire()
	defer c.session.Cancel()
	if !c.audio {
		if _, err := c.session.Gap("speech", p.Epoch, 1, media.Interval{End: samples}); err != nil {
			return rt.Reply{}, err
		}
	}
	if c.captions == 0 {
		if _, err := c.session.Gap("caption", p.Epoch, 1, media.Interval{End: durationMS}); err != nil {
			return rt.Reply{}, err
		}
	}
	if _, err := c.session.Advance("speech", p.Epoch, samples); err != nil {
		return rt.Reply{}, err
	}
	return c.session.Advance("caption", p.Epoch, durationMS)
}
