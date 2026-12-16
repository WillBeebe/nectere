//go:build !google3

package link

import (
	"bytes"
	"context"

	"github.com/WillBeebe/comlink/handset"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
)

// Prefix identifies Scriptum batches for Phone.HandleData.
const Prefix = "nectere/scriptum/v1\n"

const maxBatch = 8 << 20

func encode(payload []byte) ([]byte, error) {
	if len(payload) == 0 || len(payload) > maxBatch {
		return nil, handset.ErrInvalidDataFrame
	}
	return append([]byte(Prefix), payload...), nil
}

func decode(data []byte) ([]byte, error) {
	body, ok := bytes.CutPrefix(data, []byte(Prefix))
	if !ok || len(body) == 0 || len(body) > maxBatch {
		return nil, handset.ErrInvalidDataFrame
	}
	return body, nil
}

// SendOnCall uses a caller-owned, already answered handset call. Both ends
// must have enabled binary data channel v2. Success means submission only.
func SendOnCall(ctx context.Context, phone *handset.Phone, call string, peer nex.Public, payload []byte) error {
	if phone == nil || !phone.BinaryDataChannelEnabled(call) {
		return circuit.ErrInvalid
	}
	got, _, err := phone.AcceptedPeer(call)
	if err != nil || got.ID() != peer.ID() {
		return circuit.ErrInvalid
	}
	data, err := encode(payload)
	if err != nil {
		return err
	}
	defer clear(data)
	_, err = phone.SendData(ctx, call, data)
	return err
}

// Handler is for phone.HandleData(Prefix, Handler(call, peer, receive)).
// The handset authenticates, decrypts and reassembles the message before
// dispatch. Pin the accepted call and sender independently of its contents.
func Handler(call string, peer nex.Public, receive func([]byte) error) handset.DataHandler {
	peerID := peer.ID()
	return func(id string, sender nex.Public, data []byte) (string, error) {
		if call == "" || id != call || receive == nil || sender.Validate() != nil || sender.ID() != peerID {
			return "", circuit.ErrInvalid
		}
		body, err := decode(data)
		if err != nil {
			return "", err
		}
		// Comlink clears the original after returning from the callback.
		return "", receive(bytes.Clone(body))
	}
}
