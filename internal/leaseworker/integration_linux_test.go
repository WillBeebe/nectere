//go:build linux

package leaseworker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Exercise the real user service manager and kernel. Set the variable on a
// Linux machine provisioned as described in the README.
func integrationSpec(t *testing.T) Spec {
	t.Helper()
	if os.Getenv("NECTERE_TEST_LEASE_WORKER") != "1" {
		t.Skip("set NECTERE_TEST_LEASE_WORKER=1 to exercise systemd and bubblewrap")
	}
	spec := testProfile(t)
	spec.WriteDirs = []string{"out"}
	if err := os.Mkdir(filepath.Join(spec.Workspace, "out"), 0700); err != nil {
		t.Fatal(err)
	}
	return spec
}

func TestLinuxWorkerFilesystemAndDescendants(t *testing.T) {
	spec := integrationSpec(t)
	if err := os.WriteFile(filepath.Join(spec.Workspace, "input"), []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	spec.Command = []string{"/bin/sh", "-ec", `
		test "$(cat input)" = data
		if (echo no > forbidden) 2>/dev/null; then exit 1; fi
		/bin/sh -ec 'if (echo no > input) 2>/dev/null; then exit 1; fi; echo yes > out/child'
		(sleep 1; echo orphan > out/late) &
		echo success
	`}
	out, err := Run(t.Context(), spec, spec.Workspace, time.Now().Add(10*time.Second))
	if err != nil || !strings.Contains(out, "success") {
		t.Fatalf("run: %v, output %q", err, out)
	}
	if b, err := os.ReadFile(filepath.Join(spec.Workspace, "out/child")); err != nil || string(b) != "yes\n" {
		t.Fatalf("granted child write: %q, %v", b, err)
	}
	time.Sleep(1200 * time.Millisecond)
	for _, name := range []string{"forbidden", "out/late"} {
		if _, err := os.Stat(filepath.Join(spec.Workspace, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected %s: %v", name, err)
		}
	}
}

func TestLinuxWorkerLifetimeAndCgroup(t *testing.T) {
	for _, action := range []string{"expiry", "cancel"} {
		t.Run(action, func(t *testing.T) {
			spec := integrationSpec(t)
			spec.CPUPercent = 25
			// The marker identifies the live process from the host even with
			// a private PID namespace in the worker.
			marker := fmt.Sprintf("lease-test-%d", time.Now().UnixNano())
			spec.Command = []string{"/bin/sh", "-ec", `(while :; do echo tick >> out/beats; sleep 0.1; done) & wait`, marker}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			deadline := time.Now().Add(10 * time.Second)
			if action == "expiry" {
				deadline = time.Now().Add(3 * time.Second)
			}
			done := make(chan error, 1)
			go func() {
				output, err := Run(ctx, spec, spec.Workspace, deadline)
				if err != nil {
					err = fmt.Errorf("%w: %s", err, output)
				}
				done <- err
			}()
			beats := filepath.Join(spec.Workspace, "out/beats")
			for {
				if _, err := os.Stat(beats); err == nil {
					break
				}
				select {
				case err := <-done:
					t.Fatalf("worker exited before child started: %v", err)
				case <-time.After(20 * time.Millisecond):
				}
			}
			cgroup := processCgroup(t, marker)
			for name, want := range map[string]string{"memory.max": strconv.FormatInt(spec.MemoryBytes, 10), "memory.swap.max": "0", "pids.max": "64"} {
				b, err := os.ReadFile(filepath.Join(cgroup, name))
				if err != nil || strings.TrimSpace(string(b)) != want {
					t.Fatalf("%s = %q, want %s (%v)", name, b, want, err)
				}
			}
			b, err := os.ReadFile(filepath.Join(cgroup, "cpu.max"))
			var quota, period int64
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fmt.Sscan(string(b), &quota, &period); err != nil || period <= 0 || 4*quota != period {
				t.Fatalf("cpu.max = %q", b)
			}
			if action == "cancel" {
				cancel()
			}
			if err := <-done; err == nil {
				t.Fatal("interrupted worker reported success")
			}
			stat, err := os.Stat(beats)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(350 * time.Millisecond)
			after, err := os.Stat(beats)
			if err != nil || stat.Size() != after.Size() {
				t.Fatalf("child continued writing after %s", action)
			}
		})
	}
}

func processCgroup(t *testing.T, marker string) string {
	t.Helper()
	procs, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range procs {
		pid := filepath.Join("/proc", p.Name())
		if _, err := strconv.Atoi(p.Name()); err != nil {
			continue
		}
		args, _ := os.ReadFile(filepath.Join(pid, "cmdline"))
		if !bytes.Contains(args, []byte(marker)) {
			continue
		}
		b, err := os.ReadFile(filepath.Join(pid, "cgroup"))
		if err != nil {
			continue
		}
		path, ok := strings.CutPrefix(strings.TrimSpace(string(b)), "0::")
		if ok && strings.HasPrefix(filepath.Base(path), "nectere-lease-") {
			return filepath.Join("/sys/fs/cgroup", path)
		}
	}
	t.Fatal("could not locate worker process in its transient cgroup")
	return ""
}

func TestLinuxWorkerGoToolchainAndCaches(t *testing.T) {
	spec := integrationSpec(t)
	goExe, err := filepath.EvalSymlinks("/usr/bin/go")
	if err != nil {
		goExe = "/usr/bin/go"
	}
	if _, err := os.Stat(goExe); err != nil {
		t.Skipf("go binary unavailable at /usr/bin/go: %v", err)
	}
	if err := os.WriteFile(filepath.Join(spec.Workspace, "go.mod"), []byte("module example.com/bwrapcheck\n\ngo 1.22\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(spec.Workspace, "main_test.go"), []byte(`package main

import (
	"os"
	"testing"
	"time"
)

func TestSandboxEnvAndTZ(t *testing.T) {
	if got := os.Getenv("GOWORK"); got != "off" {
		t.Fatalf("GOWORK = %q, want off", got)
	}
	if got := os.Getenv("GOPROXY"); got != "off" {
		t.Fatalf("GOPROXY = %q, want off", got)
	}
	if got := os.Getenv("GOCACHE"); got != "/gocache" {
		t.Fatalf("GOCACHE = %q, want /gocache", got)
	}
	if _, err := time.LoadLocation("America/Los_Angeles"); err != nil {
		t.Fatalf("LoadLocation failed (missing /usr/share/zoneinfo?): %v", err)
	}
}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	cacheDir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spec.MemoryBytes = 1 << 30
	spec.CPUPercent = 200
	spec.TimeoutSeconds = 30
	spec.WriteDirs = nil
	spec.Env = map[string]string{
		"GOWORK":      "off",
		"GOPROXY":     "off",
		"GOENV":       "off",
		"GOTOOLCHAIN": "local",
		"GOMAXPROCS":  "2",
	}
	spec.GoBuildCacheDir = cacheDir
	if modCache := os.Getenv("GOMODCACHE"); modCache != "" {
		if eval, sErr := filepath.EvalSymlinks(modCache); sErr == nil {
			if info, stErr := os.Stat(eval); stErr == nil && info.IsDir() {
				spec.GoModCacheDir = eval
			}
		}
	}
	spec.Command = []string{"/usr/bin/go", "test", "-count=1", "-v", "."}
	if err := Probe(t.Context(), spec); err != nil {
		t.Fatalf("Probe with Go caches failed: %v", err)
	}
	out, err := Run(t.Context(), spec, spec.Workspace, time.Now().Add(30*time.Second))
	if err != nil || !strings.Contains(out, "PASS") {
		t.Fatalf("go test inside bwrap failed: err=%v output=%q", err, out)
	}

	// Verify read-only sibling FARI_WIRE mount via --ro-bind-fd and non-zero stderr surfacing.
	wireParent := t.TempDir()
	wireDir := filepath.Join(wireParent, "fari", "wire")
	if err := os.MkdirAll(wireDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wireDir, "wire.txt"), []byte("wire-ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	wireSpec := integrationSpec(t)
	wireSpec.FariWireDir = wireDir
	wireSpec.Command = []string{"/bin/sh", "-ec", `
		test "$FARI_WIRE" = /fari-wire
		test "$(cat "$FARI_WIRE/wire.txt")" = wire-ok
		if (echo no > "$FARI_WIRE/write-attempt") 2>/dev/null; then exit 1; fi
		echo wire-ro-ok
	`}
	if err := Probe(t.Context(), wireSpec); err != nil {
		t.Fatalf("Probe with FariWireDir failed: %v", err)
	}
	wireOut, err := Run(t.Context(), wireSpec, wireSpec.Workspace, time.Now().Add(15*time.Second))
	if err != nil || !strings.Contains(wireOut, "wire-ro-ok") {
		t.Fatalf("FARI_WIRE bwrap run failed: err=%v out=%q", err, wireOut)
	}

	failSpec := integrationSpec(t)
	failSpec.Command = []string{"/bin/sh", "-ec", `echo "stderr diagnostic marker" >&2; exit 1`}
	if _, failErr := Run(t.Context(), failSpec, failSpec.Workspace, time.Now().Add(15*time.Second)); failErr == nil || !strings.Contains(failErr.Error(), "stderr diagnostic marker") {
		t.Fatalf("expected non-zero exit error to surface stderr diagnostic, got %v", failErr)
	}
}
