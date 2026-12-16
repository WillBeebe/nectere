//go:build !google3

package codex

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/WillBeebe/comlink/handset"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
)

// A binary v2 message carries prefix | kind | 16-byte request ID | payload.
// Both requests and replies are authenticated and encrypted by Comlink.
const (
	// Keep Scriptum's original v1 prefix so existing ring peers interoperate.
	rpcPrefix          = "nectere/scriptum/rpc/v1\n"
	rpcRequest    byte = 1
	rpcSuccess    byte = 2
	rpcFailure    byte = 3
	rpcHeader          = len(rpcPrefix) + 1 + 16
	rpcWindow          = 8
	maxRPCPayload      = 8 << 20
	maxRPCError        = 4096
)

type rpcPeer struct {
	call, id             string
	tx, pending, serving chan struct{}
}

// Each peer object pins exactly one answered call and its remote phone.
type rpcKey struct {
	peer *rpcPeer
	id   [16]byte
}

type rpcResult struct {
	body []byte
	err  error
}

// RPC runs bidirectional requests over existing Comlink calls. The service
// verifies transport identities only. The handler must authorize each operation
// and verify any application-level signatures before using its contents.
type RPC struct {
	phone     *handset.Phone
	handle    func(peerID string, payload []byte) ([]byte, error)
	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once

	mu      sync.Mutex
	peers   map[string]*rpcPeer
	waiting map[rpcKey]chan rpcResult
}

// NewRPC registers one RPC service on a caller-owned phone. Use one service
// for all peers on that phone, and close it before registering a replacement.
// A handler can run concurrently with other requests and must return errors
// safe for its peer. The peer ID is the authenticated remote handset owner.
// A nil handler permits outgoing calls and rejects incoming requests.
func NewRPC(phone *handset.Phone, handler func(peerID string, payload []byte) ([]byte, error)) *RPC {
	ctx, cancel := context.WithCancel(context.Background())
	r := &RPC{phone: phone, handle: handler, ctx: ctx, cancel: cancel,
		peers: make(map[string]*rpcPeer), waiting: make(map[rpcKey]chan rpcResult)}
	if phone != nil {
		phone.HandleData(rpcPrefix, r.receive)
	} else {
		cancel()
	}
	return r
}

// Bind pins one call per peer and enables binary v2. Both endpoints must
// complete Bind before starting requests. Supply the independently trusted
// remote handset owner key, distinct from any writer identity.
func (r *RPC) Bind(call string, peer nex.Public) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx.Err() != nil {
		return handset.ErrDataChannelClosed
	}
	got, _, err := r.phone.AcceptedPeer(call)
	if err != nil || peer.Validate() != nil || got.ID() != peer.ID() {
		return circuit.ErrInvalid
	}
	id := peer.ID()
	if old := r.peers[id]; old != nil && old.call != call {
		return errors.New("codex rpc: peer already bound")
	}
	r.phone.EnableBinaryDataChannel(call, true)
	if !r.phone.BinaryDataChannelEnabled(call) {
		return handset.ErrDataChannelClosed
	}
	if r.peers[id] == nil {
		r.peers[id] = &rpcPeer{call: call, id: id, tx: make(chan struct{}, 1),
			pending: make(chan struct{}, rpcWindow), serving: make(chan struct{}, 2*rpcWindow)}
	}
	return nil
}

// Call returns the handler's response, matching both the bound peer and the
// request ID. Requests and responses are each limited to 8 MiB. Set a
// deadline for a silent or lost peer. Cancellation cannot retract a request
// that was already delivered. No retry is implicit.
func (r *RPC) Call(ctx context.Context, peerID string, payload []byte) ([]byte, error) {
	if len(payload) > maxRPCPayload {
		return nil, handset.ErrDataMessageTooLarge
	}
	r.mu.Lock()
	p := r.peers[peerID]
	r.mu.Unlock()
	if r.ctx.Err() != nil {
		return nil, handset.ErrDataChannelClosed
	}
	if p == nil {
		return nil, circuit.ErrInvalid
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, handset.ErrDataChannelClosed
	case p.pending <- struct{}{}:
		defer func() { <-p.pending }()
	}

	key := rpcKey{peer: p}
	rand.Read(key.id[:])
	done := make(chan rpcResult, 1)
	r.mu.Lock()
	r.waiting[key] = done
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.waiting, key)
		r.mu.Unlock()
	}()

	sendCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(r.ctx, cancel)
	err := r.send(sendCtx, key, rpcRequest, payload)
	stop()
	cancel()
	if err != nil {
		// Close can interrupt SendData after the peer has received the
		// request but before the transport ACK. Report the same closure
		// as a request already waiting on its reply.
		if r.ctx.Err() != nil && ctx.Err() == nil {
			return nil, handset.ErrDataChannelClosed
		}
		return nil, err
	}
	select {
	case res := <-done:
		return res.body, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, handset.ErrDataChannelClosed
	}
}

// Serialize one whole message per direction to bound reassembly even when
// many multi-frame requests target the same peer. Never hold tx for a reply.
func (r *RPC) send(ctx context.Context, key rpcKey, kind byte, payload []byte) error {
	p := key.peer
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.ctx.Done():
		return handset.ErrDataChannelClosed
	case p.tx <- struct{}{}:
		defer func() { <-p.tx }()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	actual, _, err := r.phone.AcceptedPeer(p.call)
	if err != nil || actual.ID() != p.id || !r.phone.BinaryDataChannelEnabled(p.call) {
		return handset.ErrDataChannelClosed
	}
	wire := make([]byte, rpcHeader+len(payload))
	copy(wire, rpcPrefix)
	wire[len(rpcPrefix)] = kind
	copy(wire[len(rpcPrefix)+1:], key.id[:])
	copy(wire[rpcHeader:], payload)
	defer clear(wire)
	_, err = r.phone.SendData(ctx, p.call, wire)
	return err
}

func (r *RPC) receive(call string, sender nex.Public, wire []byte) (string, error) {
	if len(wire) < rpcHeader || len(wire) > rpcHeader+maxRPCPayload || !bytes.HasPrefix(wire, []byte(rpcPrefix)) {
		return "", handset.ErrInvalidDataFrame
	}
	r.mu.Lock()
	peer := r.peers[sender.ID()]
	r.mu.Unlock()
	if r.ctx.Err() != nil || peer == nil || peer.call != call || !r.phone.BinaryDataChannelEnabled(call) {
		return "", circuit.ErrInvalid
	}
	key := rpcKey{peer: peer, id: [16]byte(wire[len(rpcPrefix)+1 : rpcHeader])}
	body := wire[rpcHeader:]
	switch kind := wire[len(rpcPrefix)]; kind {
	case rpcRequest:
		// The handset clears wire on return. Never wait for a handler or
		// submit a reply on the read loop that also processes transport ACKs.
		select {
		case peer.serving <- struct{}{}:
			go r.serve(key, bytes.Clone(body))
		default:
			return "", handset.ErrDataTooManyTransfers
		}
	case rpcSuccess, rpcFailure:
		if kind == rpcFailure && len(body) > maxRPCError {
			return "", handset.ErrInvalidDataFrame
		}
		r.mu.Lock()
		ch := r.waiting[key]
		delete(r.waiting, key)
		r.mu.Unlock()
		if ch == nil {
			return "", nil // Late or duplicate reply.
		}
		if kind == rpcFailure {
			ch <- rpcResult{err: fmt.Errorf("codex rpc: peer: %s", body)}
		} else {
			ch <- rpcResult{body: bytes.Clone(body)}
		}
	default:
		return "", handset.ErrInvalidDataFrame
	}
	return "", nil
}

func (r *RPC) serve(key rpcKey, body []byte) {
	defer func() { <-key.peer.serving }()
	if r.ctx.Err() != nil {
		return
	}
	var result []byte
	var err error
	if r.handle == nil {
		err = errors.New("no request handler")
	} else {
		result, err = r.handle(key.peer.id, body)
	}
	kind := rpcSuccess
	if len(result) > maxRPCPayload {
		err = handset.ErrDataMessageTooLarge
	}
	if err != nil {
		kind = rpcFailure
		msg := err.Error()
		result = []byte(msg[:min(maxRPCError, len(msg))])
	}
	ctx, cancel := context.WithTimeout(r.ctx, 30*time.Second)
	defer cancel()
	// A failed reply has no alternate return channel. The requester applies
	// its own deadline and decides whether the operation can be retried.
	_ = r.send(ctx, key, kind, result)
}

// Close unregisters the RPC handler and wakes callers. The caller still owns
// the phone and its calls. An application handler already running may finish.
func (r *RPC) Close() error {
	r.closeOnce.Do(func() {
		r.cancel()
		if r.phone != nil {
			r.phone.HandleData(rpcPrefix, nil)
		}
	})
	return nil
}
