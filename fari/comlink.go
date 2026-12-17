//go:build !google3

package fari

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/comlink/handset"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Endpoint binds one Stream to a caller-owned, answered Comlink call. Use
// Bind to construct it and send through this endpoint for the call's lifetime.
type Endpoint struct {
	stream   *Stream
	phone    *handset.Phone
	peer     string
	remoteID string
	localID  string
	tx       sync.Mutex
	failed   atomic.Bool
}

// Bind checks the accepted call against the independently pinned handset
// and decision author. Both phones must have binary channel v2 enabled.
// Register the endpoint's Handler before either side sends.
func (s *Stream) Bind(phone *handset.Phone, peerPhone, peerAuthor nex.Public) (*Endpoint, error) {
	if peerPhone.Validate() != nil || peerAuthor.Validate() != nil {
		return nil, errors.New("fari: invalid peer keys")
	}
	e := &Endpoint{stream: s, phone: phone, peer: peerPhone.ID(), remoteID: peerAuthor.ID()}
	switch e.remoteID {
	case s.authors["a"]:
		e.localID = s.authors["b"]
	case s.authors["b"]:
		e.localID = s.authors["a"]
	default:
		return nil, errors.New("fari: unknown peer author")
	}
	if err := e.ready(); err != nil {
		return nil, err
	}
	return e, nil
}

func (e *Endpoint) ready() error {
	if e.failed.Load() || e.phone == nil || !e.phone.BinaryDataChannelEnabled(e.stream.callID) {
		return errors.New("fari: active binary call required")
	}
	actual, _, err := e.phone.AcceptedPeer(e.stream.callID)
	if err != nil || actual.ID() != e.peer {
		return errors.New("fari: unexpected Comlink peer")
	}
	return nil
}

// Send signs and submits one turn. The returned frame reflects local admission.
// A nonempty ID paired with an error means delivery is uncertain. Retire that
// call and use a fresh stream. A successful send alone proves no peer action.
func (e *Endpoint) Send(ctx context.Context, key nex.Identity, kind string, tokens []uint16, replyTo string) (Frame, error) {
	e.tx.Lock()
	defer e.tx.Unlock()
	if err := ctx.Err(); err != nil {
		return Frame{}, err
	}
	if err := e.ready(); err != nil {
		return Frame{}, err
	}
	raw, frame, err := e.stream.sign(e.localID, key, kind, tokens, replyTo)
	if err != nil {
		return Frame{}, err
	}
	wire := append([]byte(e.stream.Prefix()), raw...)
	clear(raw)
	defer clear(wire)
	_, err = e.phone.SendData(ctx, e.stream.callID, wire)
	if err != nil {
		e.failed.Store(true)
	}
	return frame, err
}

// Handler returns a Comlink data handler for stream.Prefix() (Prefix for v0,
// PrefixV1 for v1). Install it via phone.HandleData(stream.Prefix(), endpoint.Handler(receive)).
// For multiple Fari calls on a phone, use one prefix handler that dispatches by call ID.
// The receive callback runs inline and should return promptly.
func (e *Endpoint) Handler(receive func(Frame)) handset.DataHandler {
	prefix := []byte(e.stream.Prefix())
	return func(call string, sender nex.Public, data []byte) (string, error) {
		body, ok := bytes.CutPrefix(data, prefix)
		if !ok || call != e.stream.callID || sender.Validate() != nil || sender.ID() != e.peer || receive == nil {
			return "", errors.New("fari: unexpected call, sender or data frame")
		}
		if err := e.ready(); err != nil {
			return "", err
		}
		frame, err := e.stream.Open(e.remoteID, body)
		if err != nil {
			return "", err
		}
		receive(frame)
		return "", nil
	}
}
