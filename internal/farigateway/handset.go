//go:build !google3

package farigateway

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Config belongs to one operator-controlled route, never an API caller.
type Config struct {
	Phone      endpoint.Config       `json:"phone"`
	Local      *endpoint.LocalConfig `json:"local,omitempty"`
	Endpoint   string                `json:"endpoint,omitempty"`
	Token      string                `json:"token,omitempty"`
	CA         string                `json:"ca,omitempty"`
	PeerNumber string                `json:"peer_number"`
	PeerPhone  nex.Public            `json:"peer_phone"`
	PeerAuthor nex.Public            `json:"peer_author"`
	Author     nex.Identity          `json:"author"`
}

const (
	callLifetime = 5 * time.Minute
	setupTimeout = 15 * time.Second
)

var vocabulary = nex.Hash("nectere/ada-fari/v1:teach-json,echo,part-utf8-fd00-or-u16,end-or-cancel,refer-text")

// A dedicated handset supports one outstanding request. Different inboxes
// use independent credentials, sockets and Comlink numbers.
type station struct {
	cfg      Config
	phone    *endpoint.Phone
	author   nex.Public
	inbound  bool
	active   atomic.Pointer[call]
	events   chan endpoint.Event
	rings    chan endpoint.Event
	shutdown context.CancelFunc
}

type call struct {
	*station
	id     string
	ctx    context.Context
	stop   context.CancelFunc
	bind   func() (*fari.Endpoint, error)
	frames chan delivery
}

// Stamp the verified delivery before queueing. A recorder callback or busy
// consumer can otherwise make a burst of parts look like a series of pauses.
type delivery struct {
	frame fari.Frame
	at    time.Time
}

func connect(ctx context.Context, cfg Config, inbound bool, shutdown context.CancelFunc) (*station, error) {
	pub, err := cfg.Author.Public()
	if err != nil || cfg.PeerNumber == "" || cfg.PeerNumber == cfg.Phone.Credential.Number ||
		cfg.PeerPhone.Validate() != nil || cfg.PeerAuthor.Validate() != nil || cfg.Phone.Credential.Owner.Validate() != nil {
		return nil, errors.New("invalid Comlink route or author")
	}
	ids := map[string]bool{}
	for _, k := range []nex.Public{pub, cfg.PeerAuthor, cfg.PeerPhone, cfg.Phone.Credential.Owner} {
		if ids[k.ID()] {
			return nil, errors.New("use distinct handset and Fari author keys")
		}
		ids[k.ID()] = true
	}
	s := &station{cfg: cfg, author: pub, inbound: inbound, events: make(chan endpoint.Event, 8), rings: make(chan endpoint.Event, 4), shutdown: shutdown}
	cfg.Phone.Local = cfg.Local
	s.phone, err = endpoint.Connect(ctx, cfg.Phone, cfg.Endpoint, cfg.Token, cfg.CA, s.notify)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (s *station) notify(ev endpoint.Event) {
	switch ev.Type {
	case "disconnected":
		s.shutdown()
	case "ring":
		select {
		case s.rings <- ev:
		default:
			s.shutdown()
		}
	case "answer", "reject":
		select {
		case s.events <- ev:
		default:
			s.shutdown()
		}
	case "closed", "hangup":
		if c := s.active.Load(); c != nil && c.id == ev.Call {
			c.stop()
		}
	}
}

// Install the handler before answering. The first incoming frame can arrive
// before Act returns, so both sides bind lazily to the already accepted call.
func (s *station) start(ctx context.Context, id string) *call {
	ctx, stop := context.WithTimeout(ctx, callLifetime)
	c := &call{station: s, id: id, ctx: ctx, stop: stop, frames: make(chan delivery, 32)}
	s.active.Store(c)
	s.phone.EnableBinaryDataChannel(id, true)
	c.bind = sync.OnceValues(func() (*fari.Endpoint, error) {
		key, number, err := s.phone.AcceptedPeer(id)
		if err != nil || number != s.cfg.PeerNumber || key.ID() != s.cfg.PeerPhone.ID() {
			return nil, errUnavailable
		}
		a, b := s.author, s.cfg.PeerAuthor
		if s.inbound {
			a, b = b, a
		}
		stream, err := fari.NewV1(id, vocabulary, a, b)
		if err != nil {
			return nil, err
		}
		return stream.Bind(s.phone, s.cfg.PeerPhone, s.cfg.PeerAuthor)
	})
	s.phone.HandleData(fari.PrefixV1, func(callID string, from nex.Public, data []byte) (string, error) {
		if callID != id {
			return "", errInvalid
		}
		ep, err := c.bind()
		if err == nil {
			_, err = ep.Handler(func(f fari.Frame) {
				select {
				case c.frames <- delivery{frame: f, at: time.Now()}:
				default:
					stop()
				}
			})(callID, from, data)
		}
		if err != nil {
			stop()
		}
		return "", err
	})
	return c
}

func (c *call) close() {
	c.stop()
	c.active.CompareAndSwap(c, nil)
	c.phone.HandleData(fari.PrefixV1, nil)
	c.hangup(c.id, "hangup")
}

func (s *station) hangup(id, action string) {
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	_ = s.phone.Act(ctx, id, action, "")
}

func (c *call) send(ctx context.Context, kind string, tokens []uint16, ref string) (fari.Frame, error) {
	ep, err := c.bind()
	if err != nil {
		return fari.Frame{}, err
	}
	return ep.Send(ctx, c.cfg.Author, kind, tokens, ref)
}

func (c *call) receive(ctx context.Context) (fari.Frame, error) {
	f, _, err := c.receiveAt(ctx)
	return f, err
}

func (c *call) receiveAt(ctx context.Context) (fari.Frame, time.Time, error) {
	select {
	case d := <-c.frames:
		return d.frame, d.at, ctx.Err()
	case <-ctx.Done():
		return fari.Frame{}, time.Time{}, ctx.Err()
	}
}

func (s *station) dial(ctx context.Context, open message) (*call, error) {
	setup, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	id, err := s.phone.Dial(setup, s.cfg.PeerNumber)
	if err != nil {
		return nil, err
	}
	c := s.start(ctx, id)
	defer context.AfterFunc(c.ctx, cancel)()
	if err := c.handshake(setup, open); err != nil {
		c.close()
		return nil, err
	}
	return c, nil
}
