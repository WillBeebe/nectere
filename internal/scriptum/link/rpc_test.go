//go:build !google3

package link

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

	"github.com/WillBeebe/comlink/handset"
	"github.com/WillBeebe/nexum/v3/circuit"
)

func localRPCs(t *testing.T, handler func(int, string, []byte) ([]byte, error)) ([nodes]*RPC, [nodes]string) {
	t.Helper()
	m := testMesh(t)
	dir, err := os.MkdirTemp("/tmp", "rpc-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var services [nodes]*RPC
	var events [nodes]chan handset.Event
	var ids [nodes]string
	for i := range nodes {
		ids[i] = m.pins[i].Owner.ID()
		var peers []string
		for j := range nodes {
			if i != j {
				peers = append(peers, m.pins[j].Number)
			}
		}
		cfg := handset.Config{
			Identity: m.phones[i], Credential: m.pins[i],
			Roots: map[string]string{"scriptum": base64.StdEncoding.EncodeToString(m.pins[i].Mother)},
			Local: &handset.LocalConfig{Dir: dir, Peers: peers, Only: true},
		}
		events[i] = make(chan handset.Event, 16)
		phone, err := handset.ConnectWithOptions(ctx, cfg, "", "", "",
			func(e handset.Event) { events[i] <- e }, handset.ConnectOptions{MaxCalls: nodes - 1})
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
	for i := range nodes {
		for j := range i {
			a, b := services[i], services[j]
			call, err := a.phone.Dial(ctx, m.pins[j].Number)
			if err != nil {
				t.Fatal(err)
			}
			wait(j, call, "ring")
			if b.Bind(call, m.pins[i].Owner) == nil {
				t.Fatal("bound a ringing phone")
			}
			if err := b.phone.Act(ctx, call, "answer", ""); err != nil {
				t.Fatal(err)
			}
			wait(i, call, "answer")
			if a.Bind(call, m.pins[i].Owner) == nil {
				t.Fatal("bound an incorrect remote key")
			}
			if err := a.Bind(call, m.pins[j].Owner); err != nil {
				t.Fatal(err)
			}
			if err := b.Bind(call, m.pins[i].Owner); err != nil {
				t.Fatal(err)
			}
		}
	}
	return services, ids
}

func TestRPCFullDuplex(t *testing.T) {
	rpcs, ids := localRPCs(t, func(node int, peerID string, payload []byte) ([]byte, error) {
		return append([]byte(fmt.Sprintf("%d/%s/", node, peerID)), payload...), nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	start := make(chan struct{})
	for from := range nodes {
		for to := range nodes {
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
	if _, err := a.Call(ctx, ids[1], make([]byte, maxBatch+1)); !errors.Is(err, handset.ErrDataMessageTooLarge) {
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
	if err := <-second; !errors.Is(err, handset.ErrDataChannelClosed) {
		t.Fatalf("request during close: %v", err)
	}
	if _, err := a.Call(ctx, ids[1], nil); !errors.Is(err, handset.ErrDataChannelClosed) {
		t.Fatalf("call after close: %v", err)
	}
}
