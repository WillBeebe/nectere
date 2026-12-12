//go:build linux

package leaseworker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestWorkspaceLockRejectsOverlappingRoots(t *testing.T) {
	root := t.TempDir()
	first := filepath.Join(root, "first")
	second := filepath.Join(root, "second")
	for _, path := range []string{first, second} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	locked, err := lockWorkspace(first)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFiles(locked)
	for _, path := range []string{root, first} {
		if files, err := lockWorkspace(path); err == nil {
			closeFiles(files)
			t.Fatalf("acquired overlapping workspace %q", path)
		}
	}
	other, err := lockWorkspace(second)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFiles(other)
	symlink := filepath.Join(root, "alias")
	if err := os.Symlink(first, symlink); err != nil {
		t.Fatal(err)
	}
	if files, err := lockWorkspace(symlink); err == nil {
		closeFiles(files)
		t.Fatal("opened symlink workspace")
	}
}

func TestInspectWorkspaceRejectsWritableHardlinksAndSockets(t *testing.T) {
	root := t.TempDir()
	rw := filepath.Join(root, "write")
	if err := os.Mkdir(rw, 0700); err != nil {
		t.Fatal(err)
	}
	spec := Spec{Workspace: root, WriteDirs: []string{"write"}}
	if err := inspectWorkspace(context.Background(), spec); err != nil {
		t.Fatal(err)
	}
	original := filepath.Join(t.TempDir(), "original")
	if err := os.WriteFile(original, []byte("unchanged"), 0600); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(rw, "alias")
	if err := os.Link(original, alias); err != nil {
		t.Fatal(err)
	}
	if err := inspectWorkspace(context.Background(), spec); err == nil {
		t.Fatal("accepted hardlink in write grant")
	}
	if err := os.Remove(alias); err != nil {
		t.Fatal(err)
	}
	socket, err := net.Listen("unix", filepath.Join(root, "sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer socket.Close()
	if err := inspectWorkspace(context.Background(), spec); err == nil {
		t.Fatal("exposed socket in read-only workspace")
	}
}

func TestLeaseOutputBounded(t *testing.T) {
	var dst boundedOutput
	source := bytes.Repeat([]byte("a"), 2*maxOutput)
	if n, err := io.Copy(&dst, bytes.NewReader(source)); err != nil || n != int64(len(source)) {
		t.Fatalf("copy returned %d, %v", n, err)
	}
	if dst.buf.Len() != maxOutput || !strings.HasSuffix(dst.String(), "[output truncated]") {
		t.Fatalf("incorrect truncation at %d bytes", dst.buf.Len())
	}
}

func TestLeaseOutputTruncatesAtCodepoint(t *testing.T) {
	for _, r := range []string{"é", "中", "🪴"} {
		for split := 1; split < len(r); split++ {
			prefix := strings.Repeat("x", maxOutput-split)
			var out boundedOutput
			_, _ = io.WriteString(&out, prefix+r)
			if got := out.String(); got != prefix+"\n[output truncated]" {
				t.Errorf("split a %d-byte code point after %d bytes", len(r), split)
			}
		}
	}
}

func TestCoordinatorProcessHandleDetectsDeathWithControlSocketOpen(t *testing.T) {
	cmd := exec.Command("/bin/sleep", "30")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	fd, err := unix.PidfdOpen(cmd.Process.Pid, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(pair[0])
	defer unix.Close(pair[1])
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stop, err := watchCoordinator(pair[0], fd, cancel)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("process death did not revoke the worker")
	}
}

func TestLinuxWorkerStopsWhenCoordinatorDies(t *testing.T) {
	const helper = "NECTERE_TEST_COORDINATOR_SPEC"
	if payload := os.Getenv(helper); payload != "" {
		var spec Spec
		if err := json.Unmarshal([]byte(payload), &spec); err != nil {
			t.Fatal(err)
		}
		output, err := Run(t.Context(), spec, spec.Workspace, time.Now().Add(45*time.Second))
		t.Fatalf("worker returned before coordinator was killed: %v, %q", err, output)
	}
	spec := integrationSpec(t)
	spec.TimeoutSeconds = 45
	marker := filepath.Base(spec.Workspace) + "-" + time.Now().Format("150405.000000000")
	spec.Command = []string{"/bin/sh", "-ec", "(while :; do echo heartbeat >> out/beat; sleep .05; done) & wait", marker}
	payload, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestLinuxWorkerStopsWhenCoordinatorDies$")
	cmd.Env = append(os.Environ(), helper+"="+string(payload))
	var diagnostic bytes.Buffer
	cmd.Stdout, cmd.Stderr = &diagnostic, &diagnostic
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	defer func() { _ = cmd.Process.Kill(); <-done }()
	readyBy := time.Now().Add(10 * time.Second)
	for {
		if stat, err := os.Stat(filepath.Join(spec.Workspace, "out/beat")); err == nil && stat.Size() > 0 {
			break
		}
		if time.Now().After(readyBy) {
			t.Fatal("worker never wrote its heartbeat")
		}
		select {
		case <-done:
			t.Fatalf("coordinator exited early: %s", diagnostic.String())
		case <-time.After(20 * time.Millisecond):
		}
	}
	group := processCgroup(t, marker)
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-done
	stoppedBy := time.Now().Add(3 * time.Second)
	for time.Now().Before(stoppedBy) {
		events, err := os.ReadFile(filepath.Join(group, "cgroup.events"))
		if errors.Is(err, os.ErrNotExist) || (err == nil && strings.Contains(string(events), "populated 0\n")) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("worker cgroup remained populated after the coordinator died")
}
