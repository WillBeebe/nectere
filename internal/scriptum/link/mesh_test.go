//go:build !google3

package link

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/nexum/v3/circuit"
)

func testMesh(t *testing.T) *Mesh {
	t.Helper()
	m, err := New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	return m
}

func TestMeshAllDirections(t *testing.T) {
	m := testMesh(t)
	var wg sync.WaitGroup
	for from := range nodes {
		for to := range nodes {
			if from == to {
				continue
			}
			wg.Go(func() {
				want := []byte{byte(from), byte(to), 0, 0xff}
				for range 2 {
					got, err := m.Send(t.Context(), from, to, want)
					if err != nil || !bytes.Equal(got, want) {
						t.Errorf("%d -> %d: got %x (%v)", from, to, got, err)
						return
					}
					got[0]++
					if want[0] != byte(from) {
						t.Error("sender and receiver share a buffer")
					}
				}
			})
		}
	}
	wg.Wait()
}

func TestMeshLimitsAndClose(t *testing.T) {
	m := testMesh(t)
	data := make([]byte, maxBatch+1)
	for _, pair := range [][2]int{{-1, 1}, {1, 3}, {0, 0}} {
		if _, err := m.Send(t.Context(), pair[0], pair[1], data[:1]); err == nil {
			t.Fatalf("accepted invalid route %v", pair)
		}
	}
	for _, bad := range [][]byte{nil, data} {
		if _, err := m.Send(t.Context(), 0, 1, bad); err == nil {
			t.Fatalf("accepted %d bytes", len(bad))
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := m.Send(ctx, 0, 1, data[:1]); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %v", err)
	}
	data[maxBatch-1] = 1
	if got, err := m.Send(t.Context(), 0, 1, data[:maxBatch]); err != nil || !bytes.Equal(got, data[:maxBatch]) {
		t.Fatalf("boundary transfer: got %d bytes (%v)", len(got), err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Send(t.Context(), 0, 1, data[:1]); !errors.Is(err, endpoint.ErrDataChannelClosed) {
		t.Fatalf("send after close: %v", err)
	}
}

func TestEncryptedBatchValidation(t *testing.T) {
	m := testMesh(t)
	tx, rx := m.ends[0][1], m.ends[1][0]
	a, b := m.pins[0], m.pins[1]
	want := bytes.Repeat([]byte("an unpublished edit\n"), 4000)
	packets, err := tx.seal(t.Context(), m.phones[0], a.Number, b.Number, want)
	if err != nil || len(packets) != 2 || bytes.Contains(packets[0].Body, want[:128]) {
		t.Fatalf("expected two encrypted frames, got %d (%v)", len(packets), err)
	}
	reject := func(peer circuit.Credential, batch []circuit.Packet) {
		t.Helper()
		if got, err := rx.open(t.Context(), peer, batch); err == nil || got != nil {
			t.Fatal("accepted invalid transfer")
		}
	}
	reject(a, packets[:1])
	reject(a, packets[1:])
	reject(a, []circuit.Packet{packets[0], packets[0]})
	reject(m.pins[2], packets)
	wrong := a
	wrong.Owner = m.pins[2].Owner
	reject(wrong, packets)
	packets[1].Body[0] ^= 1
	reject(a, packets)
	packets[1].Body[0] ^= 1
	if got, err := rx.open(t.Context(), a, packets); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("failed transfer advanced relay state: %v", err)
	}
	reject(a, packets) // duplicate on an already advanced circuit
}

func TestHandlerPinsAndDetaches(t *testing.T) {
	m := testMesh(t)
	id, peer := m.ends[0][1].state.ID, m.pins[0].Owner
	var received []byte
	handler := Handler(id, peer, func(data []byte) error { received = data; return nil })
	data, err := encode([]byte("change"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handler(id, m.pins[2].Owner, data); err == nil {
		t.Fatal("accepted wrong peer")
	}
	if _, err := handler(m.ends[0][2].state.ID, peer, data); err == nil {
		t.Fatal("accepted wrong call")
	}
	if _, err := handler(id, peer, data[1:]); err == nil || received != nil {
		t.Fatal("accepted malformed message")
	}
	if _, err := handler(id, peer, data); err != nil {
		t.Fatal(err)
	}
	clear(data)
	if string(received) != "change" {
		t.Fatal("callback retained handset buffer")
	}
}
