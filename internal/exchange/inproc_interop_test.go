//go:build !google3

package exchange

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
)

func resolveOrBuildTestHandset(t *testing.T) string {
	t.Helper()
	if raw := strings.TrimSpace(os.Getenv(testHandsetEnv)); raw != "" {
		bin, reason := resolveTestHandset(raw)
		if reason != "" {
			t.Skip(reason)
		}
		return bin
	}
	// Try building the sibling comlink checkout (used in split-ws) via a scratch
	// -modfile so no replace directive is ever written into the repo.
	outBin := filepath.Join(t.TempDir(), "comlink")
	comlinkDir, err := filepath.Abs(filepath.Join("..", "..", "..", "comlink"))
	if err == nil {
		if st, serr := os.Stat(filepath.Join(comlinkDir, "cmd", "comlink", "main.go")); serr == nil && st.Mode().IsRegular() {
			modDir := t.TempDir()
			goMod, rerr1 := os.ReadFile(filepath.Join(comlinkDir, "go.mod"))
			goSum, rerr2 := os.ReadFile(filepath.Join(comlinkDir, "go.sum"))
			if rerr1 == nil && rerr2 == nil {
				scratchMod := filepath.Join(modDir, "go.mod")
				if os.WriteFile(scratchMod, goMod, 0o600) == nil && os.WriteFile(filepath.Join(modDir, "go.sum"), goSum, 0o600) == nil {
					if nexumDir, nerr := filepath.Abs(filepath.Join("..", "..", "..", "nexum")); nerr == nil {
						if nst, nserr := os.Stat(filepath.Join(nexumDir, "go.mod")); nserr == nil && nst.Mode().IsRegular() {
							edit := exec.Command("go", "mod", "edit", "-modfile="+scratchMod, "-replace=github.com/WillBeebe/nexum/v3="+nexumDir)
							edit.Dir = comlinkDir
							edit.Env = append(os.Environ(), "GOWORK=off")
							if out, eerr := edit.CombinedOutput(); eerr != nil {
								t.Fatalf("go mod edit scratch comlink modfile: %v\n%s", eerr, out)
							}
						}
					}
					build := exec.Command("go", "build", "-modfile="+scratchMod, "-o", outBin, "./cmd/comlink")
					build.Dir = comlinkDir
					build.Env = append(os.Environ(), "GOWORK=off")
					if out, berr := build.CombinedOutput(); berr == nil {
						return outBin
					} else {
						t.Logf("sibling comlink build skipped (%v): %s", berr, strings.TrimSpace(string(out)))
					}
				}
			}
		}
	}
	// Fallback: build directly from the module graph (works when comlink is published or GOFLAGS sets -modfile).
	build := exec.Command("go", "build", "-o", outBin, "github.com/WillBeebe/comlink/cmd/comlink")
	build.Env = append(os.Environ(), "GOWORK=off")
	if out, err := build.CombinedOutput(); err == nil {
		return outBin
	} else {
		t.Skipf("%s not set and could not build comlink handset (%v: %s)", testHandsetEnv, err, strings.TrimSpace(string(out)))
	}
	return ""
}

func runBidirectionalComputeLease(t *testing.T, a, b *comlinkbridge.Bridge) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()

	first, err := newKeys("first")
	if err != nil {
		t.Fatal(err)
	}
	second, err := newKeys("second")
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp("/tmp", "ex-io-")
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
		spec := leaseworker.Spec{
			Workspace:      ws,
			Command:        []string{"/bin/sh", "-ec", "echo hello > out/test"},
			WriteDirs:      []string{"out"},
			CPUPercent:     100,
			MemoryBytes:    1 << 30,
			TimeoutSeconds: 60,
		}
		pins, err := other.public()
		if err != nil {
			t.Fatal(err)
		}
		localPins, err := local.public()
		if err != nil {
			t.Fatal(err)
		}
		cfg := Config{
			Dir:      dir,
			Machine:  fabrica.Machine{ID: local.Party.PartyID, CPUMilli: 1000, MemoryMiB: 1024},
			Profile:  compute.Profile{Name: "example", Isolation: compute.Cooperative, Outputs: []string{"out/test"}, Spec: spec},
			Peer:     peer.Number,
			DaemonID: peer.Federation.DaemonPublic().ID(),
			Pins:     pins,
			Enabled:  true,
		}
		runner := &fakeExchangeRunner{
			spec: spec,
			pub:  localPins.Grant,
			writeFn: func(ws string, j compute.Job) error {
				return os.WriteFile(filepath.Join(ws, "out", "test"), []byte("hello:"+j.Request.RequestID+"\n"), 0o600)
			},
		}
		go func() { done <- serve(ctx, self, cfg, local, runner) }()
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
				t.Fatalf("pairing timeout for %s: %v", c.Machine.ID, err)
			case err := <-done:
				done <- err
				t.Fatalf("service exited early: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
		}
	}

	a.Federation.SendHeartbeats(ctx)
	b.Federation.SendHeartbeats(ctx)
	for _, client := range []Config{ca, cb} {
		wait, finish := context.WithTimeout(ctx, 15*time.Second)
		for {
			r, err := Call(wait, client.Dir, Command{Op: "availability"})
			if err == nil && r.Available && r.Quote != nil && r.Quote.Provider == client.Pins.Party.PartyID {
				break
			}
			select {
			case <-wait.Done():
				finish()
				t.Fatalf("%s missing peer availability: %v", client.Machine.ID, err)
			case <-time.After(50 * time.Millisecond):
			}
		}
		finish()
	}

	exercise := func(label string, client, provider Config, clientBridge, providerBridge *comlinkbridge.Bridge) {
		t.Helper()
		reqID := "interop-" + label
		req := fabrica.ReserveRequest{
			Owner:           client.Machine.ID,
			AllowedMachines: []string{provider.Machine.ID},
			RequestID:       reqID,
			DurationSeconds: 60,
			CPUMilli:        1000,
			MemoryMiB:       1024,
		}
		j := compute.Job{
			Request:       req,
			TaskID:        nex.Hash(reqID),
			Generation:    1,
			Provider:      provider.Machine.ID,
			Profile:       "example",
			ProfileDigest: provider.Profile.Spec.Digest(provider.Profile.Spec.Workspace),
			Deadline:      time.Now().UTC().Truncate(time.Second).Add(time.Minute),
			Isolation:     compute.Cooperative,
			Outputs:       []string{"out/test"},
		}
		send := func(cmd Command) compute.Decision {
			res, err := Call(ctx, client.Dir, cmd)
			if err != nil || res.Decision == nil {
				t.Fatalf("%s %s: %v", label, cmd.Op, err)
			}
			return *res.Decision
		}
		grant := send(Command{Op: "reserve", Job: &j})
		if grant.State != compute.Granted || grant.Fence < 1 || len(grant.Request.ProtocolID) != 64 {
			t.Fatalf("%s grant unexpected: state=%s fence=%d proto=%q reason=%q", label, grant.State, grant.Fence, grant.Request.ProtocolID, grant.Reason)
		}
		// Both carriers must observe the opened agreement bound to the live call.
		for _, pair := range []struct {
			name string
			br   *comlinkbridge.Bridge
			peer string
		}{
			{"client", clientBridge, providerBridge.Number},
			{"provider", providerBridge, clientBridge.Number},
		} {
			cl, callID, err := pair.br.ComputeCall(pair.peer)
			if err != nil {
				t.Fatalf("%s %s ComputeCall: %v", label, pair.name, err)
			}
			if _, err := cl.AgreementViewOnCall(ctx, grant.Request.ProtocolID, callID); err != nil {
				t.Fatalf("%s %s AgreementViewOnCall: %v", label, pair.name, err)
			}
		}
		// Idempotent replay on reserve.
		if replay := send(Command{Op: "reserve", Job: &j}); replay.Fence != grant.Fence || replay.State != compute.Granted || replay.Request.ProtocolID != grant.Request.ProtocolID {
			t.Fatalf("%s duplicate reserve changed grant: %+v vs %+v", label, replay, grant)
		}
		// Start, poll to Released, verify signed evidence, and release replay.
		if got := send(Command{Op: "start", ID: reqID, Fence: grant.Fence}); got.State != compute.Running {
			t.Fatalf("%s start state = %s, want running", label, got.State)
		}
		for {
			d := send(Command{Op: "status", ID: reqID})
			if d.State == compute.Released {
				if d.Reason != "" {
					t.Fatalf("%s release reason: %s", label, d.Reason)
				}
				if _, err := compute.VerifyEvidence(j, d.Result, client.Pins.Builder); err != nil {
					t.Fatalf("%s VerifyEvidence: %v", label, err)
				}
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if got := send(Command{Op: "release", ID: reqID}); got.State != compute.Released {
			t.Fatalf("%s release replay state = %s", label, got.State)
		}
	}

	exercise("a-to-b", ca, cb, a, b)
	exercise("b-to-a", cb, ca, b, a)
}

func TestInProcToInProcComputeLease(t *testing.T) {
	a, b := pairedBridgesConfigured(t, true, true, "")
	if _, ok := a.Client.(*comlinkbridge.InProcCarrier); !ok {
		t.Fatalf("bridge A client type = %T, want *comlinkbridge.InProcCarrier", a.Client)
	}
	if _, ok := b.Client.(*comlinkbridge.InProcCarrier); !ok {
		t.Fatalf("bridge B client type = %T, want *comlinkbridge.InProcCarrier", b.Client)
	}
	runBidirectionalComputeLease(t, a, b)
}

func TestInProcSubprocessComputeLeaseInterop(t *testing.T) {
	handsetBin := resolveOrBuildTestHandset(t)
	inprocBridge, subprocBridge := pairedBridgesConfigured(t, true, false, handsetBin)

	if _, ok := inprocBridge.Client.(comlinkbridge.DirectAgreementCarrier); !ok {
		t.Fatalf("in-process carrier %T does not implement DirectAgreementCarrier", inprocBridge.Client)
	}
	if _, ok := subprocBridge.Client.(*comlinkbridge.Client); !ok {
		t.Fatalf("subprocess carrier type = %T, want *comlinkbridge.Client", subprocBridge.Client)
	}
	if _, ok := subprocBridge.Client.(comlinkbridge.DirectAgreementCarrier); ok {
		t.Fatalf("subprocess carrier %T unexpectedly implements DirectAgreementCarrier", subprocBridge.Client)
	}

	// Exercises both inproc -> subprocess (session.OpenTerms + SendData vs MCP agreement_view)
	// and subprocess -> inproc (MCP agreement_open vs session.View + AcceptedPeer).
	runBidirectionalComputeLease(t, inprocBridge, subprocBridge)
}
