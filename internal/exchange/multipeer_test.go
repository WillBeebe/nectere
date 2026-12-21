package exchange

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

func makeTestPeer(t *testing.T, id, numHex, daemonHex string) (secrets, PeerConfig) {
	t.Helper()
	k, err := newKeys(id)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := k.public()
	if err != nil {
		t.Fatal(err)
	}
	return k, PeerConfig{
		Peer:     strings.Repeat(numHex, 128),
		DaemonID: strings.Repeat(daemonHex, 64),
		Pins:     pub,
	}
}

func makeMultiPeerConfig(t *testing.T, id string, peers []PeerConfig) Config {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "state")
	ws := filepath.Join(root, "ws")
	if err := mkPrivateDir(dir); err != nil {
		t.Fatal(err)
	}
	if err := mkPrivateDir(filepath.Join(ws, "out")); err != nil {
		t.Fatal(err)
	}
	return Config{
		Dir:        dir,
		Credential: filepath.Join(root, "cred"),
		Machine:    fabrica.Machine{ID: id, CPUMilli: 1000, MemoryMiB: 1024},
		Profile: compute.Profile{
			Name:      "compile-object-v1",
			Isolation: compute.Cooperative,
			Outputs:   []string{"out/exchange.o"},
			Spec: leaseworker.Spec{
				Workspace:      ws,
				Command:        []string{"/bin/sh", "-ec", "true"},
				WriteDirs:      []string{"out"},
				CPUPercent:     100,
				MemoryBytes:    1024 << 20,
				TimeoutSeconds: 60,
			},
		},
		Peers:   peers,
		Enabled: true,
	}
}

func mkPrivateDir(p string) error {
	if err := os.MkdirAll(p, 0o700); err != nil {
		return err
	}
	return os.Chmod(p, 0o700)
}

func TestMultiPeerConfigValidationAndResolve(t *testing.T) {
	_, peerA := makeTestPeer(t, "hz-a", "a", "1")
	_, peerB := makeTestPeer(t, "hz-b", "b", "2")

	cfg := makeMultiPeerConfig(t, "mac", []PeerConfig{peerA, peerB})
	if err := cfg.validate(); err != nil {
		t.Fatalf("valid multi-peer config failed: %v", err)
	}

	gotA, err := cfg.ResolvePeer("hz-a")
	if err != nil || gotA.Peer != peerA.Peer {
		t.Fatalf("ResolvePeer(hz-a) = %v, %v", gotA.Peer, err)
	}
	gotB, err := cfg.ResolvePeer(peerB.Peer)
	if err != nil || gotB.Pins.Party.PartyID != "hz-b" {
		t.Fatalf("ResolvePeer(number) = %v, %v", gotB.Pins.Party.PartyID, err)
	}
	if _, err := cfg.ResolvePeer(""); err == nil || !strings.Contains(err.Error(), "hz-a, hz-b") {
		t.Fatalf("expected ambiguity error listing sorted peers, got %v", err)
	}
	if _, err := cfg.ResolvePeer("missing"); err == nil {
		t.Fatal("expected error for unknown peer")
	}

	// Mixing single peer and peers slice must fail closed.
	mixed := cfg
	mixed.Peer = peerA.Peer
	if err := mixed.validate(); err == nil {
		t.Fatal("expected error when mixing peer and peers")
	}

	// Duplicate party ID must fail.
	dupParty := peerB
	dupParty.Pins.Party.PartyID = "hz-a"
	cfgDup := makeMultiPeerConfig(t, "mac", []PeerConfig{peerA, dupParty})
	if err := cfgDup.validate(); err == nil {
		t.Fatal("expected error for duplicate party ID")
	}

	// Duplicate Comlink number must fail.
	dupNum := peerB
	dupNum.Peer = peerA.Peer
	cfgDupNum := makeMultiPeerConfig(t, "mac", []PeerConfig{peerA, dupNum})
	if err := cfgDupNum.validate(); err == nil {
		t.Fatal("expected error for duplicate Comlink number")
	}
}

func TestMultiPeerProbeIsolationAndRouting(t *testing.T) {
	now := time.Date(2026, 12, 14, 16, 0, 0, 0, time.UTC)
	kHub, hubPeer := makeTestPeer(t, "mac", "0", "0")
	kA, peerA := makeTestPeer(t, "hz-a", "a", "1")
	kB, peerB := makeTestPeer(t, "hz-b", "b", "2")

	hubCfg := makeMultiPeerConfig(t, "mac", []PeerConfig{peerA, peerB})
	cfgA := makeMultiPeerConfig(t, "hz-a", []PeerConfig{hubPeer})
	cfgB := makeMultiPeerConfig(t, "hz-b", []PeerConfig{hubPeer})

	hub := &endpoint{config: hubCfg, keys: kHub, clock: func() time.Time { return now }}
	provA := &endpoint{config: cfgA, keys: kA, clock: func() time.Time { return now }}
	provB := &endpoint{config: cfgB, keys: kB, clock: func() time.Time { return now }}

	callA := "call-hub-a"
	callB := "call-hub-b"
	provA.circuitFn = func() (comlinkbridge.Carrier, string, error) { return nil, callA, nil }
	provB.circuitFn = func() (comlinkbridge.Carrier, string, error) { return nil, callB, nil }

	// Hub uses per-peer routing for rpcFn; track which circuit is active.
	activeCall := callA
	hub.circuitFn = func() (comlinkbridge.Carrier, string, error) { return nil, activeCall, nil }
	hub.rpcFn = func(ctx context.Context, peer string, payload []byte) ([]byte, error) {
		switch peer {
		case peerA.Peer:
			return provA.handle(ctx, hubPeer.Peer, callA, payload)
		case peerB.Peer:
			return provB.handle(ctx, hubPeer.Peer, callB, payload)
		default:
			return nil, errUnavailable
		}
	}
	provA.rpcFn = func(ctx context.Context, _ string, payload []byte) ([]byte, error) {
		activeCall = callA
		return hub.handle(ctx, peerA.Peer, callA, payload)
	}
	provB.rpcFn = func(ctx context.Context, _ string, payload []byte) ([]byte, error) {
		activeCall = callB
		return hub.handle(ctx, peerB.Peer, callB, payload)
	}

	// Probe ONLY peer A bidirectionally.
	activeCall = callA
	if err := hub.probePeer(t.Context(), peerA); err != nil {
		t.Fatalf("hub probe A: %v", err)
	}
	if err := provA.probePeer(t.Context(), hubPeer); err != nil {
		t.Fatalf("provA probe hub: %v", err)
	}

	// Peer A is ready, peer B is NOT ready.
	if !hub.readyFor(peerA.Peer, callA) {
		t.Fatal("expected peer A ready on hub")
	}
	if hub.readyFor(peerB.Peer, callB) {
		t.Fatal("peer B must NOT be ready after only peer A probed")
	}

	// Offer to peer A succeeds and is signed by peer A's grant key.
	activeCall = callA
	offerResp, err := hub.request(t.Context(), Command{Op: "offer", Peer: "hz-a"})
	if err != nil {
		t.Fatalf("offer hz-a: %v", err)
	}
	if offerResp.Offer == nil || offerResp.Offer.Provider != "hz-a" || offerResp.Offer.Request.Owner != "mac" {
		t.Fatalf("unexpected offer from hz-a: %+v", offerResp.Offer)
	}

	// Offer to peer B fails (unprobed).
	activeCall = callB
	if _, err := hub.request(t.Context(), Command{Op: "offer", Peer: "hz-b"}); err == nil {
		t.Fatal("expected offer hz-b to fail before peer B is probed")
	}

	// Now probe peer B bidirectionally and check multi-peer paired + offer hz-b.
	if err := hub.probePeer(t.Context(), peerB); err != nil {
		t.Fatalf("hub probe B: %v", err)
	}
	if err := provB.probePeer(t.Context(), hubPeer); err != nil {
		t.Fatalf("provB probe hub: %v", err)
	}

	offerB, err := hub.request(t.Context(), Command{Op: "offer", Peer: "hz-b"})
	if err != nil {
		t.Fatalf("offer hz-b: %v", err)
	}
	if offerB.Offer == nil || offerB.Offer.Provider != "hz-b" || offerB.Offer.Request.Owner != "mac" {
		t.Fatalf("unexpected offer from hz-b: %+v", offerB.Offer)
	}

	// Wire message containing non-empty peer field must be rejected by handle.
	badWire, _ := json.Marshal(message{Command: Command{Op: "offer", Peer: "hz-a", ID: strings.Repeat("a", 32)}})
	if _, err := provA.handle(t.Context(), hubPeer.Peer, callA, badWire); err == nil {
		t.Fatal("expected wire message with peer field to be rejected")
	}

	// Multi-peer paired summary lists both peers sorted.
	// Use a shared call ID in circuitFn for the summary check.
	hub.mu.Lock()
	hub.setIncomingLocked(peerA.Peer, "shared")
	hub.setOutgoingLocked(peerA.Peer, "shared", time.Now())
	hub.setIncomingLocked(peerB.Peer, "other")
	hub.setOutgoingLocked(peerB.Peer, "other", time.Now())
	hub.mu.Unlock()
	activeCall = "shared"
	summary, err := hub.request(t.Context(), Command{Op: "paired"})
	if err != nil {
		t.Fatalf("multi-peer paired: %v", err)
	}
	if !summary.Available || len(summary.Peers) != 2 {
		t.Fatalf("unexpected multi-peer summary: %+v", summary)
	}
	if summary.Peers[0].PartyID != "hz-a" || !summary.Peers[0].Available {
		t.Fatalf("expected hz-a available: %+v", summary.Peers[0])
	}
	if summary.Peers[1].PartyID != "hz-b" || summary.Peers[1].Available {
		t.Fatalf("expected hz-b unavailable on mismatched call: %+v", summary.Peers[1])
	}

	// Ensure signatures from peerA do not verify under peerB's grant key.
	sig := ed25519.Sign(kA.Grant, challenge(callA, strings.Repeat("1", 32)))
	if ed25519.Verify(peerB.Pins.Grant, challenge(callA, strings.Repeat("1", 32)), sig) {
		t.Fatal("distinct peer keys collided")
	}
}
