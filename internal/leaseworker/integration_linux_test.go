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
