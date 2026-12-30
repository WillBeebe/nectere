package link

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
	"time"

	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/fari/wire/stream"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
)

const protocol = "nectere/memoria/recall/v1"

var (
	errBootstrap = errors.New("memread: invalid local bootstrap")
	privatePath  = regexp.MustCompile(`^/tmp/memread-[0-9]{1,20}$`)
)

// Dial establishes the parent side of a single local call. Both ends need
// private, unbuffered pipes that can be closed on cancellation. After Dial
// returns the caller can close both pipes. Receive the reader's grant first.
func Dial(ctx context.Context, r io.Reader, w io.Writer) (*Conn, error) {
	return open(ctx, r, w, false)
}

// Answer is the child side of Dial. On success the child sends first.
func Answer(ctx context.Context, r io.Reader, w io.Writer) (*Conn, error) {
	return open(ctx, r, w, true)
}

// Both processes generate their own private identities. Only the two
// public credentials and the fresh local socket directory cross the pipes.
type offer struct {
	Protocol string
	Dir      string
	Phone    circuit.Credential
	Author   nex.Public
}

func number(child bool) string {
	if child {
		return "memoria0" + strings.Repeat("b", 120)
	}
	return "nectere0" + strings.Repeat("a", 120)
}

func (c *Conn) identity(child bool) (circuit.Identity, offer, error) {
	var o offer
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
	o.Phone, err = circuit.Mint(issuer, number(child), pub)
	if err != nil {
		return key, o, err
	}
	c.author, err = nex.NewIdentity()
	if err != nil {
		return key, o, err
	}
	o.Protocol = protocol
	o.Author, err = c.author.Public()
	return key, o, err
}

func writeOffer(w io.Writer, o offer) error {
	raw, err := json.Marshal(o)
	if err != nil || len(raw) > 2048 {
		return errBootstrap
	}
	data := append(binary.BigEndian.AppendUint16(nil, uint16(len(raw))), raw...)
	if n, err := w.Write(data); err != nil || n != len(data) {
		return errBootstrap
	}
	return nil
}

func readOffer(r io.Reader, child bool) (offer, error) {
	var o offer
	var size [2]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return o, errBootstrap
	}
	n := binary.BigEndian.Uint16(size[:])
	if n == 0 || n > 2048 {
		return o, errBootstrap
	}
	data := make([]byte, n)
	if _, err := io.ReadFull(r, data); err != nil || json.Unmarshal(data, &o) != nil ||
		o.Protocol != protocol || o.Phone.Number != number(child) || o.Phone.Verify() != nil ||
		o.Author.Validate() != nil || o.Phone.Owner.ID() == o.Author.ID() ||
		child && o.Dir != "" || !child && !privatePath.MatchString(o.Dir) {
		return offer{}, errBootstrap
	}
	canonical, err := json.Marshal(o)
	if err != nil || !bytes.Equal(data, canonical) {
		return offer{}, errBootstrap
	}
	return o, nil
}

func open(ctx context.Context, r io.Reader, w io.Writer, child bool) (*Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	release := context.AfterFunc(ctx, func() {
		if reader, ok := r.(io.Closer); ok {
			reader.Close()
		}
		if writer, ok := w.(io.Closer); ok {
			writer.Close()
		}
	})
	defer release()
	c := &Conn{sending: child, events: make(chan endpoint.Event, 1), inbox: make(chan stream.Frame, 1)}
	c.done, c.stop = context.WithCancelCause(context.Background())
	if err := c.bootstrap(ctx, r, w, child); err != nil {
		c.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	return c, nil
}

func (c *Conn) bootstrap(ctx context.Context, r io.Reader, w io.Writer, child bool) error {
	key, self, err := c.identity(child)
	if err != nil {
		return err
	}
	if !child {
		c.dir, err = os.MkdirTemp("/tmp", "memread-")
		if err != nil {
			return err
		}
		self.Dir = c.dir
		if err := writeOffer(w, self); err != nil {
			return err
		}
	}
	peer, err := readOffer(r, !child)
	if err != nil {
		return err
	}
	dir := c.dir
	if child {
		dir = peer.Dir
	}
	cfg := endpoint.Config{
		Identity: key, Credential: self.Phone,
		Roots: map[string]string{
			self.Phone.Number[:8]: base64.StdEncoding.EncodeToString(self.Phone.Mother),
			peer.Phone.Number[:8]: base64.StdEncoding.EncodeToString(peer.Phone.Mother),
		},
		Local: &endpoint.LocalConfig{Dir: dir, Peers: []string{peer.Phone.Number}, Only: true},
	}
	c.phone, err = endpoint.Connect(ctx, cfg, "", "", "", c.notify)
	if err != nil {
		return err
	}
	var call string
	if child {
		if err := writeOffer(w, self); err != nil {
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
		if child {
			if ev.Type != "ring" {
				return errBootstrap
			}
			call = ev.Call
			if err := c.phone.Act(ctx, call, "answer", ""); err != nil {
				return err
			}
		} else if ev.Type != "answer" || ev.Call != call {
			return errBootstrap
		}
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done.Done():
		return context.Cause(c.done)
	}
	if err := c.bind(call, self, peer); err != nil {
		return err
	}
	// The parent sends readiness only after installing its inbound handler.
	// The child waits for that byte before sending the first signed frame.
	if child {
		var ready [1]byte
		if _, err := io.ReadFull(r, ready[:]); err != nil || ready[0] != 1 {
			return errBootstrap
		}
	} else if n, err := w.Write([]byte{1}); err != nil || n != 1 {
		return errBootstrap
	}
	return ctx.Err()
}
