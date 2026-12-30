//go:build !google3

package codex

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/nexum/v3/circuit"
)

const rpcNodes = 3

func localRPCs(t *testing.T, handler func(int, string, []byte) ([]byte, error)) ([rpcNodes]*RPC, [rpcNodes]string) {
	t.Helper()
	// Keep Unix socket names short enough for macOS.
	dir, err := os.MkdirTemp("/tmp", "rpc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	issuer, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	number := func(i int) string { return fmt.Sprintf("codex000%0120d", i) }
	var services [rpcNodes]*RPC
	var events [rpcNodes]chan endpoint.Event
	var ids [rpcNodes]string
	for i := range rpcNodes {
		key, err := circuit.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		pub, err := key.Public()
		if err != nil {
			t.Fatal(err)
		}
		credential, err := circuit.Mint(issuer, number(i), pub)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = pub.ID()
		var peers []string
		for j := range rpcNodes {
			if i != j {
				peers = append(peers, number(j))
			}
		}
		cfg := endpoint.Config{
			Identity: key, Credential: credential,
			Roots: map[string]string{"codex000": base64.StdEncoding.EncodeToString(credential.Mother)},
			Local: &endpoint.LocalConfig{Dir: dir, Peers: peers, Only: true},
		}
		events[i] = make(chan endpoint.Event, 16)
		phone, err := endpoint.ConnectWithOptions(ctx, cfg, "", "", "",
			func(e endpoint.Event) { events[i] <- e }, endpoint.ConnectOptions{MaxCalls: rpcNodes - 1})
		if errors.Is(err, syscall.EPERM) {
			t.Skipf("private Unix sockets unavailable: %v", err)
		}
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(phone.Close)
		services[i] = NewRPC(phone, func(peerID string, data []byte) ([]byte, error) {
			return handler(i, peerID, data)
		})
		t.Cleanup(func() { services[i].Close() })
	}
	wait := func(i int, call, kind string) {
		t.Helper()
		select {
		case ev := <-events[i]:
			if ev.Call != call || ev.Type != kind {
				t.Fatalf("unexpected %s on %s", ev.Type, ev.Call)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	for i := range rpcNodes {
		for j := range i {
			a, b := services[i], services[j]
			caller, callee := a.phone.Config.Credential, b.phone.Config.Credential
			call, err := a.phone.Dial(ctx, callee.Number)
			if err != nil {
				t.Fatal(err)
			}
			wait(j, call, "ring")
			if b.Bind(call, caller.Owner) == nil {
				t.Fatal("bound a ringing phone")
			}
			if err := b.phone.Act(ctx, call, "answer", ""); err != nil {
				t.Fatal(err)
			}
			wait(i, call, "answer")
			if a.Bind(call, caller.Owner) == nil {
				t.Fatal("bound an incorrect remote key")
			}
			if err := a.Bind(call, callee.Owner); err != nil {
				t.Fatal(err)
			}
			if err := b.Bind(call, caller.Owner); err != nil {
				t.Fatal(err)
			}
		}
	}
	return services, ids
}

func TestRPCRequiresBoundChannel(t *testing.T) {
	rpcs, ids := localRPCs(t, func(_ int, _ string, payload []byte) ([]byte, error) { return payload, nil })
	a := rpcs[0]
	call := a.peers[ids[1]].call
	peer := rpcs[1].phone.Config.Credential.Owner
	if err := a.Bind(call, peer); err != nil {
		t.Fatal("repeated bind", err)
	}
	a.phone.EnableBinaryDataChannel(call, false)
	if err := a.Bind(call, peer); !errors.Is(err, endpoint.ErrDataChannelClosed) {
		t.Fatal("retired binding revived", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := a.Call(ctx, ids[1], []byte("v2 only")); !errors.Is(err, endpoint.ErrDataChannelClosed) {
		t.Fatal("disabled channel", err)
	}
}

func TestRPCFullDuplex(t *testing.T) {
	rpcs, ids := localRPCs(t, func(node int, peerID string, payload []byte) ([]byte, error) {
		return append([]byte(fmt.Sprintf("%d/%s/", node, peerID)), payload...), nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for from := range rpcNodes {
		for to := range rpcNodes {
			if from == to {
				continue
			}
			for seq := range 12 {
				wg.Go(func() {
					<-start
					// Both a single 48 KiB frame and a multi-frame payload.
					payload := bytes.Repeat([]byte{byte(from), byte(to), byte(seq), 0xff}, (12<<10)*(1+seq%2))
					want := append([]byte(fmt.Sprintf("%d/%s/", to, ids[from])), payload...)
					got, err := rpcs[from].Call(ctx, ids[to], payload)
					if err != nil || !bytes.Equal(got, want) {
						t.Errorf("call %d -> %d seq %d got %d bytes, want %d, err %v", from, to, seq, len(got), len(want), err)
					}
				})
			}
		}
	}
	close(start)
	wg.Wait()
	for i, r := range rpcs {
		if n := r.phone.DroppedDataCount(); n != 0 {
			t.Fatalf("node %d dropped %d frames", i, n)
		}
	}
}

func TestRPCReplyScopeAndShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	rpcs, ids := localRPCs(t, func(node int, peerID string, payload []byte) ([]byte, error) {
		switch string(payload) {
		case "stall":
			started <- struct{}{}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
			}
		case "refused":
			return nil, errors.New("generation mismatch")
		}
		return payload, nil
	})
	defer close(release)
	a := rpcs[0]
	if _, err := a.Call(ctx, "unknown", nil); !errors.Is(err, circuit.ErrInvalid) {
		t.Fatalf("unbound call: %v", err)
	}
	if _, err := a.Call(ctx, ids[1], make([]byte, maxRPCPayload+1)); !errors.Is(err, endpoint.ErrDataMessageTooLarge) {
		t.Fatalf("oversized call: %v", err)
	}
	if _, err := a.Call(ctx, ids[1], []byte("refused")); err == nil || !strings.Contains(err.Error(), "generation mismatch") {
		t.Fatalf("remote handler error: %v", err)
	}
	blocked := func(c context.Context) <-chan error {
		t.Helper()
		done := make(chan error, 1)
		go func() { _, err := a.Call(c, ids[1], []byte("stall")); done <- err }()
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		return done
	}
	c, stop := context.WithCancel(ctx)
	defer stop()
	first := blocked(c)

	// The other authenticated call cannot complete this request even with its
	// exact unpredictable ID. A stale response cannot complete another request.
	a.mu.Lock()
	var key rpcKey
	for k := range a.waiting {
		key = k
	}
	a.mu.Unlock()
	if key.peer == nil {
		t.Fatal("missing pending request")
	}
	forged := append([]byte(rpcPrefix), rpcSuccess)
	forged = append(forged, key.id[:]...)
	forged = append(forged, "wrong"...)
	other := rpcs[2].phone.Config.Credential.Owner
	if _, err := a.receive(key.peer.call, other, forged); err == nil {
		t.Fatal("claimed another phone's call")
	}
	if _, err := a.receive(a.peers[ids[2]].call, other, forged); err != nil {
		t.Fatal(err)
	}
	if got, err := a.Call(ctx, ids[1], []byte("fast")); err != nil || string(got) != "fast" {
		t.Fatalf("second response while first pending: %q (%v)", got, err)
	}
	stop()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request: %v", err)
	}
	second := blocked(ctx)
	if _, err := a.receive(key.peer.call, rpcs[1].phone.Config.Credential.Owner, forged); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-second; !errors.Is(err, endpoint.ErrDataChannelClosed) {
		t.Fatalf("request during close: %v", err)
	}
	if _, err := a.Call(ctx, ids[1], nil); !errors.Is(err, endpoint.ErrDataChannelClosed) {
		t.Fatalf("call after close: %v", err)
	}
}
