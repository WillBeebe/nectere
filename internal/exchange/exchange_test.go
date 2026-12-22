package exchange

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestComputeExchange(t *testing.T) {
	isolation := compute.Cooperative
	if runtime.GOOS == "linux" {
		if os.Getenv("NECTERE_TEST_LEASE_WORKER") != "1" {
			t.Skip("set NECTERE_TEST_LEASE_WORKER=1 on a Linux worker")
		}
		isolation = compute.Isolated
	}
	a, b := pairedBridges(t)
	ctx, cancel := context.WithTimeout(t.Context(), 55*time.Second)
	defer cancel()
	first, err := newKeys("first")
	if err != nil {
		t.Fatal(err)
	}
	second, err := newKeys("second")
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/tmp", "ex-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(root)
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 2)
	launch := func(self, peer *comlinkbridge.Bridge, local, other secrets) Config {
		dir := filepath.Join(root, local.Party.PartyID)
		ws := dir + "-work"
		makePrivateDir(t, dir)
		makePrivateDir(t, filepath.Join(ws, "out"))
		spec := leaseworker.Spec{Workspace: ws, Command: []string{"/bin/sh", "-ec", "echo hello > out/test"}, WriteDirs: []string{"out"}, CPUPercent: 100, MemoryBytes: 1 << 30, TimeoutSeconds: 60}
		pins, err := other.public()
		if err != nil {
			t.Fatal(err)
		}
		cfg := Config{Dir: dir, Machine: fabrica.Machine{ID: local.Party.PartyID, CPUMilli: 1000, MemoryMiB: 1024}, Profile: compute.Profile{Name: "example", Isolation: isolation, Outputs: []string{"out/test"}, Spec: spec}, Peer: peer.Number, DaemonID: peer.Federation.DaemonPublic().ID(), Pins: pins, Enabled: true}
		r, err := compute.NewProviderRunner(spec, isolation, dir)
		if err != nil {
			t.Fatal(err)
		}
		go func() { done <- serve(ctx, self, cfg, local, r) }()
		return cfg
	}
	ca := launch(a, b, first, second)
	cb := launch(b, a, second, first)
	defer func() {
		cancel()
		for range 2 {
			select {
			case err := <-done:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(3 * time.Second):
				t.Error("service shutdown stalled")
				return
			}
		}
	}()
	for _, c := range []Config{ca, cb} {
		for {
			r, err := Call(ctx, c.Dir, Command{Op: "paired"})
			if err == nil && r.Available {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("pairing timeout: %v", err)
			case err := <-done:
				done <- err
				t.Fatalf("service: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	// Drive the actual heartbeat transport, including expiry filtering on
	// the receiving side. A paired circuit alone does not establish capacity.
	a.Federation.SendHeartbeats(ctx)
	b.Federation.SendHeartbeats(ctx)
	for _, client := range []Config{ca, cb} {
		wait, finish := context.WithTimeout(ctx, 20*time.Second)
		for {
			r, err := Call(wait, client.Dir, Command{Op: "availability"})
			if err == nil && r.Available && r.Quote != nil {
				q := r.Quote
				if q.Provider != client.Pins.Party.PartyID || q.FreeCPU != 1000 || q.FreeMemory != 1024 ||
					q.Isolation != isolation || !q.Expires.After(time.Now()) {
					t.Fatalf("unexpected peer quote: %+v", q)
				}
				break
			}
			select {
			case <-wait.Done():
				finish()
				t.Fatalf("%s missing peer capacity after pairing: %v", client.Machine.ID, err)
			case <-time.After(100 * time.Millisecond):
			}
		}
		finish()
	}
	exercise := func(client, provider Config) {
		req := fabrica.ReserveRequest{Owner: client.Machine.ID, AllowedMachines: []string{provider.Machine.ID}, RequestID: "test-" + client.Machine.ID, DurationSeconds: 60, CPUMilli: 1000, MemoryMiB: 1024}
		j := compute.Job{Request: req, TaskID: nex.Hash(req.RequestID), Generation: 1, Provider: provider.Machine.ID, Profile: "example", ProfileDigest: provider.Profile.Spec.Digest(provider.Profile.Spec.Workspace), Deadline: time.Now().UTC().Truncate(time.Second).Add(time.Minute), Isolation: isolation, Outputs: []string{"out/test"}}
		reserve := Command{Op: "reserve", Job: &j}
		send := func(cmd Command) compute.Decision {
			res, err := Call(ctx, client.Dir, cmd)
			if err != nil || res.Decision == nil {
				t.Fatalf("%s %s: %v", client.Machine.ID, cmd.Op, err)
			}
			return *res.Decision
		}
		grant := send(reserve)
		if grant.State != compute.Granted || grant.Fence < 1 {
			t.Fatal("grant refused", grant.Reason)
		}
		if replay := send(reserve); replay.Fence != grant.Fence || replay.State != compute.Granted {
			t.Fatal("duplicate reserve changed grant")
		}
		changed := j
		changed.Generation++
		if _, err := Call(ctx, client.Dir, Command{Op: "reserve", Job: &changed}); err == nil {
			t.Fatal("conflicting request ID returned original decision")
		}
		start := Command{Op: "start", ID: req.RequestID, Fence: grant.Fence}
		if got := send(start); got.State != compute.Running {
			t.Fatal("start failed")
		}
		if _, err := Call(ctx, client.Dir, start); err == nil {
			t.Fatal("duplicate start accepted")
		}
		for {
			d := send(Command{Op: "status", ID: req.RequestID})
			if d.State == compute.Released {
				if d.Reason != "" {
					t.Fatal(d.Reason)
				}
				if _, err := compute.VerifyEvidence(j, d.Result, client.Pins.Builder); err != nil {
					t.Fatal(err)
				}
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if got := send(Command{Op: "release", ID: req.RequestID}); got.State != compute.Released {
			t.Error("release replay failed")
		}
		if replay := send(reserve); replay.Fence != grant.Fence || replay.State != compute.Released {
			t.Fatal("reserve replay lost the signed outcome")
		}
	}
	exercise(ca, cb)
	exercise(cb, ca)
}
