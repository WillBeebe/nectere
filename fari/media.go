//go:build !google3

package fari

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/fari/wire/million"
	"github.com/WillBeebe/fari/wire/picture"
	"github.com/WillBeebe/fari/wire/spectral"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Register the corresponding handler only after negotiating binary v2.
// Each payload is one complete observation, independent of generic Fari traffic.
const (
	AudioPrefix = "nectere/spectral/million8/v1\n"
	VideoPrefix = "nectere/picture/million8/v1\n"
)

// MediaRoute pins one ordered segment. Both ends must independently agree
// on Call, Segment and the ordered decision keys. Segment must identify a
// fresh run, source, lesson (if any) and starting hop or frame. Never reuse
// it after exhaustion, errors, uncertain delivery or a process restart.
// PeerPhone is the remote handset owner, separate from both decision keys.
type MediaRoute struct {
	Call, Segment               string
	PeerPhone, Sender, Receiver nex.Public
}

// MediaPhone is the accepted-call binding supplied by *endpoint.Phone.
type MediaPhone interface {
	BindBinaryCall(string, nex.Public, bool) (endpoint.BinaryCall, error)
}

func (r MediaRoute) bind(phone MediaPhone) (endpoint.BinaryCall, string, error) {
	if phone == nil || !utf8.ValidString(r.Call) || strings.TrimSpace(r.Call) == "" ||
		!utf8.ValidString(r.Segment) || strings.TrimSpace(r.Segment) == "" ||
		r.PeerPhone.Validate() != nil || r.Sender.Validate() != nil || r.Receiver.Validate() != nil ||
		r.PeerPhone.ID() == r.Sender.ID() || r.PeerPhone.ID() == r.Receiver.ID() {
		return nil, "", errors.New("fari: invalid media route")
	}
	channel, err := phone.BindBinaryCall(r.Call, r.PeerPhone, false)
	if err != nil {
		return nil, "", err
	}
	if channel == nil || !channel.Ready() {
		return nil, "", endpoint.ErrDataChannelClosed
	}
	return channel, nex.Hash([]string{"nectere/media/v1", r.Call, r.Segment}), nil
}

// SendObservation serializes signing and submission. A failure retires the
// sender. Successful submission does not establish that the peer acted.
type SendObservation[T any] func(context.Context, nex.Identity, T) error

func mediaSender[T any](channel endpoint.BinaryCall, prefix string, closeSegment func(), sign func(nex.Identity, T) ([]byte, error)) SendObservation[T] {
	var mu sync.Mutex
	return func(ctx context.Context, key nex.Identity, value T) error {
		mu.Lock()
		defer mu.Unlock()
		if err := ctx.Err(); err != nil {
			closeSegment()
			return err
		}
		if !channel.Ready() {
			closeSegment()
			return endpoint.ErrDataChannelClosed
		}
		body, err := sign(key, value)
		if err != nil {
			return err
		}
		data := append([]byte(prefix), body...)
		clear(body)
		defer clear(data)
		_, err = channel.SendData(ctx, data)
		if err != nil {
			closeSegment()
		}
		return err
	}
}

func mediaHandler[T any](r MediaRoute, channel endpoint.BinaryCall, prefix string, closeSegment func(), open func([]byte) (T, error), receive func(T)) (endpoint.DataHandler, error) {
	if receive == nil {
		return nil, errors.New("fari: missing media receiver")
	}
	peer := r.PeerPhone.ID()
	var mu sync.Mutex
	return func(call string, from nex.Public, data []byte) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		body, ok := bytes.CutPrefix(data, []byte(prefix))
		if !ok || call != r.Call || from.Validate() != nil || from.ID() != peer || !channel.Ready() {
			closeSegment()
			return "", errors.New("fari: unexpected media call, sender or prefix")
		}
		observation, err := open(body)
		if err != nil {
			closeSegment()
			return "", err
		}
		receive(observation)
		return "", nil
	}, nil
}

// BindAudioSender sends one 24-band word per hop, up to spectral.MaxTurns.
func (r MediaRoute) BindAudioSender(phone MediaPhone) (SendObservation[million.Word], error) {
	ch, id, err := r.bind(phone)
	if err != nil {
		return nil, err
	}
	tx, err := spectral.NewSender(id, r.Sender, r.Receiver)
	if err != nil {
		return nil, err
	}
	return mediaSender(ch, AudioPrefix, tx.Close, tx.Sign), nil
}

// BindAudioReceiver returns the AudioPrefix handler. The callback runs inline.
func (r MediaRoute) BindAudioReceiver(phone MediaPhone, receive func(million.Word)) (endpoint.DataHandler, error) {
	ch, id, err := r.bind(phone)
	if err != nil {
		return nil, err
	}
	rx, err := spectral.NewReceiver(id, r.Sender, r.Receiver)
	if err != nil {
		return nil, err
	}
	return mediaHandler(r, ch, AudioPrefix, rx.Close, rx.Open, receive)
}

// BindVideoSender submits both signed halves in one message, up to
// picture.MaxFrames. A big-endian uint32 gives the first envelope length.
func (r MediaRoute) BindVideoSender(phone MediaPhone) (SendObservation[picture.Words], error) {
	ch, id, err := r.bind(phone)
	if err != nil {
		return nil, err
	}
	tx, err := picture.NewSender(id, r.Sender, r.Receiver)
	if err != nil {
		return nil, err
	}
	return mediaSender(ch, VideoPrefix, tx.Close, func(key nex.Identity, frame picture.Words) ([]byte, error) {
		raw, err := tx.Sign(key, frame)
		if err != nil {
			return nil, err
		}
		defer clear(raw[0])
		defer clear(raw[1])
		data := make([]byte, 4, 4+len(raw[0])+len(raw[1]))
		binary.BigEndian.PutUint32(data, uint32(len(raw[0])))
		data = append(data, raw[0]...)
		return append(data, raw[1]...), nil
	}), nil
}

// BindVideoReceiver calls receive inline only after verifying all 144 tiles.
func (r MediaRoute) BindVideoReceiver(phone MediaPhone, receive func(picture.Words)) (endpoint.DataHandler, error) {
	ch, id, err := r.bind(phone)
	if err != nil {
		return nil, err
	}
	rx, err := picture.NewReceiver(id, r.Sender, r.Receiver)
	if err != nil {
		return nil, err
	}
	return mediaHandler(r, ch, VideoPrefix, rx.Close, func(body []byte) (picture.Words, error) {
		if len(body) < 6 {
			return picture.Words{}, errors.New("fari: missing picture envelopes")
		}
		n := binary.BigEndian.Uint32(body)
		body = body[4:]
		if n == 0 || uint64(n) >= uint64(len(body)) {
			return picture.Words{}, errors.New("fari: invalid picture split")
		}
		return rx.Open([2][]byte{body[:n], body[n:]})
	}, receive)
}
