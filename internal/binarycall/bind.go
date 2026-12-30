//go:build !google3

// Package binarycall shares the answered-call contract between Codex and
// Scriptum while supporting Comlink versions predating BindBinaryCall.
package binarycall

import (
	"context"

	"github.com/WillBeebe/comlink/delivery"
	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Call matches endpoint.BinaryCall without requiring a newer module pin.
type Call = interface {
	Ready() bool
	SendData(context.Context, []byte) (delivery.Envelope, error)
}

type binder interface {
	BindBinaryCall(call string, peer nex.Public, enable bool) (Call, error)
}

// Bind uses the handset's live call and channel binding when available.
// Only a caller that negotiated v2 should pass enable=true.
func Bind(phone *endpoint.Phone, call string, peer nex.Public, enable bool) (Call, error) {
	if phone == nil || call == "" {
		return nil, circuit.ErrInvalid
	}
	if native, ok := any(phone).(binder); ok {
		return native.BindBinaryCall(call, peer, enable)
	}
	if peer.Validate() != nil {
		return nil, circuit.ErrInvalid
	}
	b := &legacyCall{phone: phone, call: call, peer: peer.ID()}
	if !b.matchesPeer() {
		return nil, circuit.ErrInvalid
	}
	if enable {
		phone.EnableBinaryDataChannel(call, true)
	}
	if !b.Ready() {
		return nil, endpoint.ErrDataChannelClosed
	}
	return b, nil
}

// The previous API exposes call IDs and keys only. Recheck both on each
// operation. Only the native implementation can pin a channel across frames.
type legacyCall struct {
	phone *endpoint.Phone
	call  string
	peer  string
}

func (b *legacyCall) matchesPeer() bool {
	got, _, err := b.phone.AcceptedPeer(b.call)
	return err == nil && got.ID() == b.peer
}

func (b *legacyCall) Ready() bool {
	return b.phone.BinaryDataChannelEnabled(b.call) && b.matchesPeer()
}

func (b *legacyCall) SendData(ctx context.Context, payload []byte) (delivery.Envelope, error) {
	if !b.Ready() {
		env := delivery.Local(delivery.CallClosed, b.call, 0, endpoint.ErrDataChannelClosed)
		return env, delivery.Wrap(env, endpoint.ErrDataChannelClosed)
	}
	return b.phone.SendData(ctx, b.call, payload)
}
