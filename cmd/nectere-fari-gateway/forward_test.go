//go:build unix && !google3

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/agentlisten"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
)

func privateAdaPolicy(t *testing.T) (digest, path string) {
	t.Helper()
	dir := filepath.Dir(pairDir(t))
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", dir)
	if _, err := recordpolicy.Create(recordpolicy.AdaAgents, filepath.Join(dir, "test.key"), false, true); err != nil {
		t.Fatal(err)
	}
	p, err := recordpolicy.Load(recordpolicy.AdaAgents)
	if err != nil {
		t.Fatal(err)
	}
	path, err = recordpolicy.AgentSocket(p)
	if err != nil {
		t.Fatal(err)
	}
	return p.Digest(), path
}

func TestForwardRequiresPrivatePinAndChannel(t *testing.T) {
	digest, path := privateAdaPolicy(t)
	var out bytes.Buffer
	if err := forward(t.Context(), strings.Repeat("a", 64), strings.NewReader(""), &out); !errors.Is(err, errForwardPolicy) || out.Len() != 0 {
		t.Fatal("writer started with mismatched policy")
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatal("bound an unpinned listener")
	}
	for _, args := range [][]string{{"forward"}, {"forward", "-policy", strings.Repeat("A", 64)}, {"forward", "-policy", digest, "extra"}} {
		if run(t.Context(), args) == nil {
			t.Fatal("invalid forwarding arguments accepted")
		}
	}
	file, err := os.CreateTemp(filepath.Dir(path), "out")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	if channelFD(file) || !channelFD(r) || !channelFD(w) {
		t.Fatal("forwarding channel must reject ordinary files and accept SSH pipes")
	}
}

func TestForwardLeaseExpiresEvenWhenSSHStaysOpen(t *testing.T) {
	for _, renew := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			in, stdin := io.Pipe()
			defer in.Close()
			defer stdin.Close()
			go watchForwardLease(ctx, cancel, in)
			synctest.Wait()
			if renew {
				for range 5 {
					time.Sleep(3 * time.Second)
					if _, err := stdin.Write([]byte{'\n'}); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
				}
			}
			time.Sleep(12*time.Second - time.Millisecond)
			synctest.Wait()
			if ctx.Err() != nil {
				t.Fatal("lease ended while still valid")
			}
			time.Sleep(time.Millisecond)
			synctest.Wait()
			if !errors.Is(context.Cause(ctx), errForwardLease) {
				t.Fatal("a silent SSH channel kept capture active")
			}
		})
	}
}

func TestForwardPrivateAgentOnly(t *testing.T) {
	for _, stop := range []string{"eof", "cancel", "invalid-input", "revoked", "broken-output", "overflow"} {
		t.Run(stop, func(t *testing.T) {
			digest, path := privateAdaPolicy(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			in, stdin := io.Pipe()
			defer in.Close()
			defer stdin.Close()
			stdout, out := io.Pipe()
			defer stdout.Close()
			defer out.Close()
			done := make(chan error, 1)
			go func() { done <- forward(ctx, digest, in, out) }()
			reader := bufio.NewReader(stdout)
			line := func() string {
				t.Helper()
				got := make(chan string, 1)
				go func() {
					s, _ := reader.ReadString('\n')
					got <- s
				}()
				select {
				case s := <-got:
					return s
				case err := <-done:
					t.Fatalf("early forward stop: %v", err)
				case <-time.After(3 * time.Second):
					t.Fatal("forward stalled")
				}
				return ""
			}
			if line() != "nectere/ada-forward/v1\n" {
				t.Fatal("missing readiness greeting")
			}
			if _, err := stdin.Write([]byte{'\n'}); err != nil {
				t.Fatal(err)
			}
			f := farirecord.Frame{
				Op: "ada_stream", Kind: "part", From: "ada", To: "gateway", At: time.Now().UnixMilli(),
				Call: strings.Repeat("a", 64), ID: strings.Repeat("b", 64), Root: strings.Repeat("c", 64),
				Tokens: []uint16{0, 65535},
			}
			if send := agentlisten.OpenStream(ctx, path); send == nil || send(f) {
				t.Fatal("caller SSE was not explicitly denied")
			}
			send := agentlisten.Open(ctx, path, f.Call)
			if send == nil {
				t.Fatal("listener was not ready")
			}
			f.Op = "ada_agent"
			send(f)
			want, err := json.Marshal(f)
			if err != nil || line() != string(want)+"\n" {
				t.Fatal("frame changed in transit")
			}
			var wantErr error
			switch stop {
			case "eof":
				stdin.Close()
			case "cancel":
				cancel()
			case "invalid-input":
				if _, err := io.WriteString(stdin, "x"); err != nil {
					t.Fatal(err)
				}
				wantErr = errForwardChannel
			case "revoked":
				if _, err := recordpolicy.Disable(recordpolicy.AdaAgents); err != nil {
					t.Fatal(err)
				}
				wantErr = errForwardPolicy
			case "broken-output":
				stdout.Close()
				send(f)
				wantErr = errForwardChannel
			case "overflow":
				// The SSH consumer no longer reads while stdin stays open.
				for range 66 {
					send(f)
				}
				wantErr = errForwardChannel
			}
			select {
			case err := <-done:
				if !errors.Is(err, wantErr) {
					t.Fatalf("stop returned %v, want %v", err, wantErr)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("did not stop promptly")
			}
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				t.Fatal("private socket survived disconnect")
			}
		})
	}
}
