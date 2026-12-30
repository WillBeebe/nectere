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

	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/nectere/v2/internal/binarycall"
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
	bound                binarycall.Call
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
	phone     *endpoint.Phone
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
func NewRPC(phone *endpoint.Phone, handler func(peerID string, payload []byte) ([]byte, error)) *RPC {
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
		return endpoint.ErrDataChannelClosed
	}
	if peer.Validate() != nil {
		return circuit.ErrInvalid
	}
	id := peer.ID()
	if old := r.peers[id]; old != nil {
		if old.call != call {
			return errors.New("codex rpc: peer already bound")
		}
		if !old.bound.Ready() {
			return endpoint.ErrDataChannelClosed
		}
		return nil
	}
	bound, err := binarycall.Bind(r.phone, call, peer, true)
	if err != nil {
		return err
	}
	r.peers[id] = &rpcPeer{call: call, id: id, bound: bound, tx: make(chan struct{}, 1),
		pending: make(chan struct{}, rpcWindow), serving: make(chan struct{}, 2*rpcWindow)}
	return nil
}

// Call returns the handler's response, matching both the bound peer and the
// request ID. Requests and responses are each limited to 8 MiB. Set a
// deadline for a silent or lost peer. Cancellation cannot retract a request
// that was already delivered. No retry is implicit.
func (r *RPC) Call(ctx context.Context, peerID string, payload []byte) ([]byte, error) {
	if len(payload) > maxRPCPayload {
		return nil, endpoint.ErrDataMessageTooLarge
	}
	r.mu.Lock()
	p := r.peers[peerID]
	r.mu.Unlock()
	if r.ctx.Err() != nil {
		return nil, endpoint.ErrDataChannelClosed
	}
	if p == nil {
		return nil, circuit.ErrInvalid
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, endpoint.ErrDataChannelClosed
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
			return nil, endpoint.ErrDataChannelClosed
		}
		return nil, err
	}
	select {
	case res := <-done:
		return res.body, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.ctx.Done():
		return nil, endpoint.ErrDataChannelClosed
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
		return endpoint.ErrDataChannelClosed
	case p.tx <- struct{}{}:
		defer func() { <-p.tx }()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	wire := make([]byte, rpcHeader+len(payload))
	copy(wire, rpcPrefix)
	wire[len(rpcPrefix)] = kind
	copy(wire[len(rpcPrefix)+1:], key.id[:])
	copy(wire[rpcHeader:], payload)
	defer clear(wire)
	_, err := p.bound.SendData(ctx, wire)
	return err
}

func (r *RPC) receive(call string, sender nex.Public, wire []byte) (string, error) {
	if len(wire) < rpcHeader || len(wire) > rpcHeader+maxRPCPayload || !bytes.HasPrefix(wire, []byte(rpcPrefix)) {
		return "", endpoint.ErrInvalidDataFrame
	}
	r.mu.Lock()
	peer := r.peers[sender.ID()]
	r.mu.Unlock()
	if r.ctx.Err() != nil || peer == nil || peer.call != call || !peer.bound.Ready() {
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
			return "", endpoint.ErrDataTooManyTransfers
		}
	case rpcSuccess, rpcFailure:
		if kind == rpcFailure && len(body) > maxRPCError {
			return "", endpoint.ErrInvalidDataFrame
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
		return "", endpoint.ErrInvalidDataFrame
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
		err = endpoint.ErrDataMessageTooLarge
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
