//go:build linux

package decathloniso

import (
	"context"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

const liveProbeSource = `package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "missing probe mode")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "ok":
		wantEnv := map[string]string{
			"GOPROXY":     "off",
			"GOENV":       "off",
			"GOTOOLCHAIN": "local",
			"GOWORK":      "off",
			"HOME":        "/tmp",
			"TMPDIR":      "/tmp",
			"LANG":        "C",
			"PATH":        "/usr/bin:/bin",
		}
		for k, want := range wantEnv {
			if got := os.Getenv(k); got != want {
				fmt.Fprintf(os.Stderr, "env %s=%q want %q\n", k, got, want)
				os.Exit(3)
			}
		}
		fmt.Print("offline-ok\n")
	case "dial":
		if len(os.Args) < 3 {
			fmt.Fprintln(os.Stderr, "missing dial address")
			os.Exit(2)
		}
		conn, err := net.DialTimeout("tcp", os.Args[2], 2*time.Second)
		if err == nil {
			_ = conn.Close()
			fmt.Fprintf(os.Stderr, "unexpected dial success to %s\n", os.Args[2])
			os.Exit(4)
		}
		fmt.Print("dial-blocked\n")
	case "read":
		if len(os.Args) < 3 {
			fmt.Fprintln(os.Stderr, "missing target path")
			os.Exit(2)
		}
		data, err := os.ReadFile(os.Args[2])
		if err == nil {
			fmt.Fprintf(os.Stderr, "unexpected read success (%d bytes)\n", len(data))
			os.Exit(5)
		}
		if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, os.ErrPermission) {
			fmt.Fprintf(os.Stderr, "unexpected read error: %v\n", err)
			os.Exit(6)
		}
		fmt.Print("read-blocked\n")
	case "write-ro":
		if err := os.WriteFile("/workspace/escape.txt", []byte("no"), 0o600); err == nil {
			fmt.Fprintln(os.Stderr, "unexpected write success to read-only /workspace")
			os.Exit(7)
		}
		fmt.Print("ro-blocked\n")
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q\n", os.Args[1])
		os.Exit(2)
	}
}
`

func buildLiveProbeBinary(t *testing.T, destPath string) {
	t.Helper()
	goBin := filepath.Join(runtime.GOROOT(), "bin", "go")
	if _, err := os.Stat(goBin); err != nil {
		var lookErr error
		goBin, lookErr = exec.LookPath("go")
		if lookErr != nil {
			t.Skipf("go toolchain unavailable for live isolation probe: %v", lookErr)
		}
	}
	srcDir := t.TempDir()
	srcFile := filepath.Join(srcDir, "main.go")
	if err := os.WriteFile(srcFile, []byte(liveProbeSource), 0o600); err != nil {
		t.Fatalf("write probe source: %v", err)
	}
	goCache := os.Getenv("GOCACHE")
	if goCache == "" {
		goCache = filepath.Join(t.TempDir(), "gocache")
	}
	cmd := exec.Command(goBin, "build", "-trimpath", "-o", destPath, srcFile)
	cmd.Dir = srcDir
	cmd.Env = []string{
		"PATH=/usr/bin:/bin",
		"HOME=" + t.TempDir(),
		"TMPDIR=" + t.TempDir(),
		"GOCACHE=" + goCache,
		"CGO_ENABLED=0",
		"GOWORK=off",
		"GOPROXY=off",
		"GOENV=off",
		"GOTOOLCHAIN=local",
		"GOOS=linux",
		"GOARCH=" + runtime.GOARCH,
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("build live probe binary: %v\n%s", err, out)
	}
	if err := os.Chmod(destPath, 0o500); err != nil {
		t.Fatalf("chmod live probe binary: %v", err)
	}
}

func TestLiveLinuxSystemdBwrapIsolation(t *testing.T) {
	_, cand, rev, join := makeIsolatedRoots(t)
	probeHostPath := filepath.Join(cand, "probe")
	buildLiveProbeBinary(t, probeHostPath)

	sentinelPath := filepath.Join(join, "sentinel.txt")
	if err := os.WriteFile(sentinelPath, []byte("join-secret"), 0o600); err != nil {
		t.Fatalf("write join sentinel: %v", err)
	}

	probeSpec := leaseworker.Spec{
		Workspace:      cand,
		Command:        []string{"/workspace/probe", "ok"},
		MemoryBytes:    DefaultMemoryBytes,
		CPUPercent:     DefaultCPUPercent,
		TimeoutSeconds: 15,
		Env: map[string]string{
			"GOPROXY":     "off",
			"GOENV":       "off",
			"GOTOOLCHAIN": "local",
			"GOWORK":      "off",
		},
	}
	probeCtx, probeCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer probeCancel()
	if err := leaseworker.Probe(probeCtx, probeSpec); err != nil {
		t.Skipf("leaseworker.Probe unavailable on this host (skipping live sandbox proof): %v", err)
	}

	runner, err := NewRunner(nil)
	if err != nil {
		t.Fatalf("NewRunner(nil): %v", err)
	}

	runProbe := func(t *testing.T, runID string, args []string, wantStdout string) *Receipt {
		t.Helper()
		cfg := Config{
			RunID:         runID,
			CandidateRoot: cand,
			ReviewerRoot:  rev,
			JoinRoot:      join,
			Allowlist:     []string{"/workspace/probe"},
			Command:       append([]string{"/workspace/probe"}, args...),
			Timeout:       20 * time.Second,
			MemoryBytes:   DefaultMemoryBytes,
			CPUPercent:    DefaultCPUPercent,
		}
		rec, err := runner.Run(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Runner.Run(%s) failed: %v (receipt=%+v)", runID, err, rec)
		}
		if rec.ExitCode != 0 || rec.TimedOut || !rec.IdentityStable || !rec.NetworkProbeBlocked {
			t.Fatalf("unexpected receipt for %s: %+v", runID, rec)
		}
		if err := leaseworker.ValidateUnit(rec.ScopeUnit); err != nil {
			t.Fatalf("invalid scope_unit %q: %v", rec.ScopeUnit, err)
		}
		if rec.StdoutSHA256 != mustSHA256(wantStdout) {
			t.Fatalf("stdout_sha256 = %s, want sha256(%q)=%s", rec.StdoutSHA256, wantStdout, mustSHA256(wantStdout))
		}
		raw, err := MarshalReceipt(rec)
		if err != nil {
			t.Fatalf("MarshalReceipt: %v", err)
		}
		if _, err := ParseAndVerifyReceipt(raw, ReceiptDigest(raw)); err != nil {
			t.Fatalf("ParseAndVerifyReceipt: %v", err)
		}
		return rec
	}

	t.Run("normal offline run", func(t *testing.T) {
		runProbe(t, "live-offline-ok", []string{"ok"}, "offline-ok\n")
	})

	t.Run("outbound TCP dial blocked", func(t *testing.T) {
		runProbe(t, "live-outbound-blocked", []string{"dial", "1.1.1.1:80"}, "dial-blocked\n")
	})

	t.Run("host loopback TCP dial blocked", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen loopback: %v", err)
		}
		var accepted atomic.Bool
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				conn, err := ln.Accept()
				if err != nil {
					if errors.Is(err, net.ErrClosed) {
						return
					}
					return
				}
				accepted.Store(true)
				_ = conn.Close()
			}
		}()
		t.Cleanup(func() {
			_ = ln.Close()
			<-done
		})
		runProbe(t, "live-loopback-blocked", []string{"dial", ln.Addr().String()}, "dial-blocked\n")
		if accepted.Load() {
			t.Fatal("host loopback listener unexpectedly accepted a connection from sandbox")
		}
	})

	t.Run("sibling join root sentinel read blocked", func(t *testing.T) {
		runProbe(t, "live-join-read-blocked", []string{"read", sentinelPath}, "read-blocked\n")
	})

	t.Run("read-only workspace blocks write", func(t *testing.T) {
		runProbe(t, "live-workspace-ro", []string{"write-ro"}, "ro-blocked\n")
	})
}
