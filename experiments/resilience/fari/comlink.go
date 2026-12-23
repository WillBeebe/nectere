package fari

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/comlink/handset"
	"github.com/WillBeebe/fari/wire/comlink"
	"github.com/WillBeebe/fari/wire/stream"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
)

const defaultBootstrapTimeout = 10 * time.Second

var privateCtrlPath = regexp.MustCompile(`^/tmp/farictrl-[0-9]{1,20}$`)

// EndpointOption configures DialEndpoint / AnswerEndpoint.
type EndpointOption func(*endpointConfig)

type endpointConfig struct {
	hasIdentity  bool
	identity     nex.Identity
	expectedPeer *nex.Public
	timeout      time.Duration
}

// WithIdentity pins a caller-supplied Fari signing identity onto the Comlink endpoint.
func WithIdentity(id nex.Identity) EndpointOption {
	return func(c *endpointConfig) {
		c.hasIdentity = true
		c.identity = id
	}
}

// WithExpectedPeerAuthor pins the expected remote Fari public key during bootstrap.
func WithExpectedPeerAuthor(pub nex.Public) EndpointOption {
	return func(c *endpointConfig) {
		cp := pub
		c.expectedPeer = &cp
	}
}

// WithBootstrapTimeout overrides the 10s local Comlink bootstrap timeout.
func WithBootstrapTimeout(d time.Duration) EndpointOption {
	return func(c *endpointConfig) {
		if d > 0 {
			c.timeout = d
		}
	}
}

type wireFrame struct {
	frame     stream.Frame
	wireBytes int
}

// ComlinkEndpoint carries signed Fari v1 control turns over a local-only
// Comlink handset call, matching cogitamus/memread/link's security pattern.
type ComlinkEndpoint struct {
	dir       string // Owned only by the dialer.
	phone     *handset.Phone
	author    nex.Identity
	localPub  nex.Public
	peerPub   nex.Public
	roleLbl   string
	stream    *stream.Stream
	ep        *comlink.Endpoint
	events    chan handset.Event
	inbox     chan wireFrame
	done      context.Context
	stop      context.CancelCauseFunc
	closeOnce sync.Once
	closeErr  error
}

type bootstrapOffer struct {
	Protocol string             `json:"protocol"`
	Dir      string             `json:"dir,omitempty"`
	Phone    circuit.Credential `json:"phone"`
	Author   nex.Public         `json:"author"`
}

func ctrlNumber(responder bool) string {
	if responder {
		return "fctrls00" + strings.Repeat("b", 120)
	}
	return "fctrlc00" + strings.Repeat("a", 120)
}

func (c *ComlinkEndpoint) notify(ev handset.Event) {
	switch ev.Type {
	case "ring", "answer":
		select {
		case c.events <- ev:
		default:
			c.stop(ErrInvalidFrame)
		}
	case "closed", "disconnected", "hangup":
		c.stop(io.EOF)
	default:
		c.stop(ErrInvalidFrame)
	}
}

func (c *ComlinkEndpoint) initIdentity(responder bool, cfg endpointConfig) (circuit.Identity, bootstrapOffer, error) {
	var o bootstrapOffer
	issuer, err := circuit.NewIdentity()
	if err != nil {
		return circuit.Identity{}, o, err
	}
	key, err := circuit.NewIdentity()
	if err != nil {
		return key, o, err
	}
	pub, err := key.Public()
	if err != nil {
		return key, o, err
	}
	o.Phone, err = circuit.Mint(issuer, ctrlNumber(responder), pub)
	if err != nil {
		return key, o, err
	}
	if cfg.hasIdentity {
		c.author = cfg.identity
	} else {
		c.author, err = nex.NewIdentity()
		if err != nil {
			return key, o, err
		}
	}
	c.localPub, err = c.author.Public()
	if err != nil {
		return key, o, err
	}
	o.Protocol = Protocol
	o.Author = c.localPub
	return key, o, nil
}

func writeBootstrapOffer(w io.Writer, o bootstrapOffer) error {
	raw, err := json.Marshal(o)
	if err != nil || len(raw) > 2048 {
		return ErrBootstrap
	}
	data := append(binary.BigEndian.AppendUint16(nil, uint16(len(raw))), raw...)
	if n, err := w.Write(data); err != nil || n != len(data) {
		return ErrBootstrap
	}
	return nil
}

func readBootstrapOffer(r io.Reader, responder bool, expectedPeer *nex.Public) (bootstrapOffer, error) {
	var o bootstrapOffer
	var size [2]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return o, ErrBootstrap
	}
	n := binary.BigEndian.Uint16(size[:])
	if n == 0 || n > 2048 {
		return o, ErrBootstrap
	}
	data := make([]byte, n)
	if _, err := io.ReadFull(r, data); err != nil || json.Unmarshal(data, &o) != nil {
		return bootstrapOffer{}, ErrBootstrap
	}
	if o.Protocol != Protocol {
		return bootstrapOffer{}, ErrWrongProtocol
	}
	if o.Phone.Number != ctrlNumber(responder) || o.Phone.Verify() != nil ||
		o.Author.Validate() != nil || o.Phone.Owner.ID() == o.Author.ID() ||
		responder && o.Dir != "" || !responder && !privateCtrlPath.MatchString(o.Dir) {
		return bootstrapOffer{}, ErrBootstrap
	}
	if expectedPeer != nil && o.Author.ID() != expectedPeer.ID() {
		return bootstrapOffer{}, ErrAuthorMismatch
	}
	canonical, err := json.Marshal(o)
	if err != nil || !bytes.Equal(data, canonical) {
		return bootstrapOffer{}, ErrBootstrap
	}
	return o, nil
}

// DialEndpoint establishes the initiator side of a local Comlink control endpoint
// over private bootstrap pipes r and w. Callers may close r and w once DialEndpoint returns.
func DialEndpoint(ctx context.Context, r io.Reader, w io.Writer, opts ...EndpointOption) (*ComlinkEndpoint, error) {
	return openEndpoint(ctx, r, w, false, opts...)
}

// AnswerEndpoint establishes the responder side of a local Comlink control endpoint
// over private bootstrap pipes r and w.
func AnswerEndpoint(ctx context.Context, r io.Reader, w io.Writer, opts ...EndpointOption) (*ComlinkEndpoint, error) {
	return openEndpoint(ctx, r, w, true, opts...)
}

func openEndpoint(ctx context.Context, r io.Reader, w io.Writer, responder bool, opts ...EndpointOption) (*ComlinkEndpoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg := endpointConfig{timeout: defaultBootstrapTimeout}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.expectedPeer != nil && cfg.expectedPeer.Validate() != nil {
		return nil, ErrAuthorMismatch
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.timeout)
	defer cancel()
	release := context.AfterFunc(ctx, func() {
		if closer, ok := r.(io.Closer); ok {
			closer.Close()
		}
		if closer, ok := w.(io.Closer); ok {
			closer.Close()
		}
	})
	defer release()

	roleLbl := "a"
	if responder {
		roleLbl = "b"
	}
	c := &ComlinkEndpoint{
		roleLbl: roleLbl,
		events:  make(chan handset.Event, 8),
		inbox:   make(chan wireFrame, 64),
	}
	c.done, c.stop = context.WithCancelCause(context.Background())
	if err := c.bootstrap(ctx, r, w, responder, cfg); err != nil {
		c.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	return c, nil
}

func (c *ComlinkEndpoint) bootstrap(ctx context.Context, r io.Reader, w io.Writer, responder bool, cfg endpointConfig) error {
	key, self, err := c.initIdentity(responder, cfg)
	if err != nil {
		return err
	}
	if !responder {
		c.dir, err = os.MkdirTemp("/tmp", "farictrl-")
		if err != nil {
			return err
		}
		self.Dir = c.dir
		if err := writeBootstrapOffer(w, self); err != nil {
			return err
		}
	}
	peer, err := readBootstrapOffer(r, !responder, cfg.expectedPeer)
	if err != nil {
		return err
	}
	c.peerPub = peer.Author
	dir := c.dir
	if responder {
		dir = peer.Dir
	}
	hcfg := handset.Config{
		Identity:   key,
		Credential: self.Phone,
		Roots: map[string]string{
			self.Phone.Number[:8]: base64.StdEncoding.EncodeToString(self.Phone.Mother),
			peer.Phone.Number[:8]: base64.StdEncoding.EncodeToString(peer.Phone.Mother),
		},
		Local: &handset.LocalConfig{Dir: dir, Peers: []string{peer.Phone.Number}, Only: true},
	}
	c.phone, err = handset.Connect(ctx, hcfg, "", "", "", c.notify)
	if err != nil {
		return err
	}
	var call string
	if responder {
		if err := writeBootstrapOffer(w, self); err != nil {
			return err
		}
	} else {
		call, err = c.phone.Dial(ctx, peer.Phone.Number)
		if err != nil {
			return err
		}
	}
	select {
	case ev := <-c.events:
		if responder {
			if ev.Type != "ring" {
				return ErrBootstrap
			}
			call = ev.Call
			if err := c.phone.Act(ctx, call, "answer", ""); err != nil {
				return err
			}
		} else if ev.Type != "answer" || ev.Call != call {
			return ErrBootstrap
		}
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done.Done():
		return context.Cause(c.done)
	}
	if err := c.bindCall(call, self, peer, responder); err != nil {
		return err
	}
	// Both endpoints must finish bindCall (EnableBinaryDataChannel + HandleData)
	// before either sends over the Comlink data channel, even on buffered pipes.
	// Responder writes first and dialer reads first so unbuffered pipes (net.Pipe)
	// cannot deadlock while buffered pipes (os.Pipe) still serialize readiness.
	var ready [1]byte
	if responder {
		if n, err := w.Write([]byte{1}); err != nil || n != 1 {
			return ErrBootstrap
		}
		if _, err := io.ReadFull(r, ready[:]); err != nil || ready[0] != 1 {
			return ErrBootstrap
		}
	} else {
		if _, err := io.ReadFull(r, ready[:]); err != nil || ready[0] != 1 {
			return ErrBootstrap
		}
		if n, err := w.Write([]byte{1}); err != nil || n != 1 {
			return ErrBootstrap
		}
	}
	return ctx.Err()
}

func (c *ComlinkEndpoint) bindCall(call string, local, peer bootstrapOffer, responder bool) error {
	a, b := local.Author, peer.Author
	if responder {
		a, b = b, a
	}
	s, err := stream.NewV1(call, nex.Hash(Protocol), a, b)
	if err != nil {
		return err
	}
	c.stream = s
	c.phone.EnableBinaryDataChannel(call, true)
	c.ep, err = comlink.Bind(s, c.phone, peer.Phone.Owner, peer.Author)
	if err != nil {
		return err
	}
	var handleMu sync.Mutex
	var decoded *stream.Frame
	handler := c.ep.Handler(func(f stream.Frame) {
		cp := f
		decoded = &cp
	})
	prefix := []byte(s.Prefix())
	c.phone.HandleData(s.Prefix(), func(id string, sender nex.Public, data []byte) (string, error) {
		handleMu.Lock()
		defer handleMu.Unlock()
		decoded = nil
		event, err := handler(id, sender, data)
		if err != nil || decoded == nil {
			if err == nil {
				err = ErrInvalidFrame
			}
			c.stop(err)
			return event, err
		}
		wireBytes := len(data) - len(prefix)
		select {
		case c.inbox <- wireFrame{frame: *decoded, wireBytes: wireBytes}:
		default:
			c.stop(ErrInvalidFrame)
			return "", ErrInvalidFrame
		}
		return event, nil
	})
	return nil
}

func (c *ComlinkEndpoint) Stream() *stream.Stream { return c.stream }
func (c *ComlinkEndpoint) LocalAuthor() nex.Public {
	return c.localPub
}
func (c *ComlinkEndpoint) PeerAuthor() nex.Public {
	return c.peerPub
}
func (c *ComlinkEndpoint) LocalRoleLabel() string { return c.roleLbl }

// SendFrame signs and transmits one Fari frame over the Comlink data channel.
func (c *ComlinkEndpoint) SendFrame(ctx context.Context, kind string, tokens []uint16, replyTo string) (stream.Frame, int, error) {
	if err := context.Cause(ctx); err != nil {
		return stream.Frame{}, 0, err
	}
	if err := context.Cause(c.done); err != nil {
		return stream.Frame{}, 0, err
	}
	nextSeq := c.stream.Count() + 1
	wireBytes := canonicalEnvelopeSize(c.roleLbl, tokens, kind, replyTo, nextSeq)
	frame, err := c.ep.Send(ctx, c.author, kind, tokens, replyTo)
	if err != nil {
		c.stop(err)
		return frame, wireBytes, err
	}
	return frame, wireBytes, nil
}

// RecvFrame returns the next verified Fari frame received from the Comlink peer.
func (c *ComlinkEndpoint) RecvFrame(ctx context.Context) (stream.Frame, int, error) {
	if err := context.Cause(ctx); err != nil {
		return stream.Frame{}, 0, err
	}
	var wf wireFrame
	select {
	case wf = <-c.inbox:
	case <-ctx.Done():
		return stream.Frame{}, 0, context.Cause(ctx)
	case <-c.done.Done():
		select {
		case wf = <-c.inbox:
		default:
			return stream.Frame{}, 0, context.Cause(c.done)
		}
	}
	if err := context.Cause(c.done); err != nil && !errors.Is(err, io.EOF) {
		return stream.Frame{}, 0, err
	}
	return wf.frame, wf.wireBytes, nil
}

// Close stops the Comlink endpoint, closes the phone, and removes the temporary socket directory.
func (c *ComlinkEndpoint) Close() error {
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

// Dial connects to a local Comlink control peer over r/w, binds the session
// with cfg.Binding (and optional cfg.Grant), and verifies the explicit signed OpAck.
func Dial(ctx context.Context, r io.Reader, w io.Writer, cfg Config) (*Session, error) {
	now := cfg.now()
	if err := cfg.Binding.ValidateAt(now); err != nil {
		return nil, err
	}
	ep, err := DialEndpoint(ctx, r, w, cfg.endpointOptions()...)
	if err != nil {
		return nil, err
	}
	sess, err := NewSession(ep, RoleInitiator, cfg)
	if err != nil {
		ep.Close()
		return nil, err
	}
	if err := sess.Bind(ctx); err != nil {
		sess.Close()
		return nil, err
	}
	return sess, nil
}

// Answer accepts a local Comlink control connection over r/w, verifies the
// initiator's OpBind against cfg.Binding (and cfg.IssuerKey when set), sends
// explicit signed OpAck, and returns the bound Session.
func Answer(ctx context.Context, r io.Reader, w io.Writer, cfg Config) (*Session, error) {
	now := cfg.now()
	if err := cfg.Binding.ValidateAt(now); err != nil {
		return nil, err
	}
	ep, err := AnswerEndpoint(ctx, r, w, cfg.endpointOptions()...)
	if err != nil {
		return nil, err
	}
	sess, err := NewSession(ep, RoleResponder, cfg)
	if err != nil {
		ep.Close()
		return nil, err
	}
	if err := sess.AcceptBind(ctx); err != nil {
		sess.Close()
		return nil, err
	}
	return sess, nil
}
