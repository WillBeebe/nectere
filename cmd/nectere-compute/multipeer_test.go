package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
)

func makeCLIPeerPins(t *testing.T, id string) exchange.Pins {
	t.Helper()
	party, err := pactum.GenerateKeypair(id)
	if err != nil {
		t.Fatal(err)
	}
	grantPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	builderID, err := nex.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	builderPub, err := builderID.Public()
	if err != nil {
		t.Fatal(err)
	}
	return exchange.Pins{
		Party:   party.PublicDoc(),
		Grant:   grantPub,
		Builder: builderPub,
	}
}

func TestCLIMultiPeerRouting(t *testing.T) {
	now := time.Date(2026, 12, 14, 16, 30, 0, 0, time.UTC)
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	stateDir := filepath.Join(root, "state")
	wsDir := filepath.Join(root, "ws")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(wsDir, "out"), 0o700); err != nil {
		t.Fatal(err)
	}

	pinsA := makeCLIPeerPins(t, "hz-a")
	pinsB := makeCLIPeerPins(t, "hz-b")

	spec := leaseworker.Spec{
		Workspace:      wsDir,
		Command:        []string{"/bin/sh", "-ec", "true"},
		WriteDirs:      []string{"out"},
		CPUPercent:     100,
		MemoryBytes:    1024 << 20,
		TimeoutSeconds: 60,
	}
	cfg := exchange.Config{
		Dir:        stateDir,
		Credential: filepath.Join(root, "cred"),
		Machine:    fabrica.Machine{ID: "mac", CPUMilli: 1000, MemoryMiB: 1024},
		Profile: compute.Profile{
			Name:      "compile-object-v1",
			Isolation: compute.Cooperative,
			Outputs:   []string{"out/exchange.o"},
			Spec:      spec,
		},
		Peers: []exchange.PeerConfig{
			{Peer: strings.Repeat("a", 128), DaemonID: strings.Repeat("1", 64), Pins: pinsA},
			{Peer: strings.Repeat("b", 128), DaemonID: strings.Repeat("2", 64), Pins: pinsB},
		},
		Enabled: true,
	}
	cfgPath := filepath.Join(root, "provider.json")
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	// Omitting -peer for offer on a multi-peer config must fail clearly.
	var out, errBuf bytes.Buffer
	err = runCLI(t.Context(), []string{"-config", cfgPath, "offer"}, strings.NewReader(""), &out, &errBuf, runOptions{
		Now: func() time.Time { return now },
		Call: func(context.Context, string, exchange.Command) (exchange.Response, error) {
			t.Fatal("RPC must not be called when -peer is ambiguous")
			return exchange.Response{}, nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "hz-a, hz-b") {
		t.Fatalf("expected peer disambiguation error, got %v", err)
	}

	// Specifying -peer hz-b routes offer to hz-b and validates provider party ID.
	var seenPeer string
	reqID := strings.Repeat("c", 32)
	jobB := compute.Job{
		Request: fabrica.ReserveRequest{
			RequestID:       reqID,
			Owner:           "mac",
			AllowedMachines: []string{"hz-b"},
			CPUMilli:        1000,
			MemoryMiB:       1024,
			DurationSeconds: 60,
			MaxBudget:       0,
		},
		TaskID:        nex.Hash("compute/" + reqID),
		Generation:    1,
		Provider:      "hz-b",
		Profile:       "compile-object-v1",
		Isolation:     compute.Isolated,
		ProfileDigest: spec.Digest(wsDir),
		Outputs:       []string{"out/exchange.o"},
		MaxCharge:     0,
		Deadline:      now.Add(time.Minute),
	}
	out.Reset()
	err = runCLI(t.Context(), []string{"-config", cfgPath, "-peer", "hz-b", "offer"}, strings.NewReader(""), &out, &errBuf, runOptions{
		Now: func() time.Time { return now },
		Call: func(_ context.Context, _ string, cmd exchange.Command) (exchange.Response, error) {
			seenPeer = cmd.Peer
			return exchange.Response{Offer: &jobB}, nil
		},
	})
	if err != nil {
		t.Fatalf("offer -peer hz-b failed: %v", err)
	}
	if seenPeer != "hz-b" {
		t.Fatalf("expected RPC peer=hz-b, got %q", seenPeer)
	}

	// paired without -peer forwards empty peer for multi-peer summary.
	out.Reset()
	err = runCLI(t.Context(), []string{"-config", cfgPath, "paired"}, strings.NewReader(""), &out, &errBuf, runOptions{
		Call: func(_ context.Context, _ string, cmd exchange.Command) (exchange.Response, error) {
			if cmd.Peer != "" {
				t.Fatalf("expected empty peer for multi-peer paired, got %q", cmd.Peer)
			}
			return exchange.Response{
				Available: true,
				Peers: []exchange.PeerStatus{
					{PartyID: "hz-a", Peer: strings.Repeat("a", 128), Available: true},
					{PartyID: "hz-b", Peer: strings.Repeat("b", 128), Available: false},
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("multi-peer paired failed: %v", err)
	}
	if !strings.Contains(out.String(), `"party_id":"hz-a"`) {
		t.Fatalf("expected peer summary in output, got %s", out.String())
	}
}
