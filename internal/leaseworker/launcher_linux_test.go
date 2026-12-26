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
	"slices"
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

func TestSandboxFariWireArgsAndExtraMounts(t *testing.T) {
	parent := t.TempDir()
	wsDir := filepath.Join(parent, "nectere")
	wireDir := filepath.Join(parent, "fari", "wire")
	modDir := filepath.Join(parent, "modcache")
	buildDir := filepath.Join(parent, "buildcache")
	for _, d := range []string{wsDir, wireDir, modDir, buildDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	spec := Spec{
		Workspace:       wsDir,
		Command:         []string{"/usr/bin/go", "test", "."},
		MemoryBytes:     128 << 20,
		CPUPercent:      100,
		TimeoutSeconds:  30,
		GoModCacheDir:   modDir,
		GoBuildCacheDir: buildDir,
		FariWireDir:     wireDir,
		Env:             map[string]string{"GOWORK": "off"},
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("spec.Validate: %v", err)
	}

	baseArgs := buildSandboxBaseArgs(spec, "")
	if !slices.Contains(baseArgs, "--clearenv") {
		t.Fatalf("expected --clearenv in sandbox base args: %v", baseArgs)
	}
	args, opened, err := appendSandboxExtraMountArgs(baseArgs, spec, 1)
	if err != nil {
		t.Fatalf("appendSandboxExtraMountArgs: %v", err)
	}
	defer closeFiles(opened)
	if len(opened) != 3 {
		t.Fatalf("expected 3 opened cache/wire fds, got %d", len(opened))
	}

	// Verify FariWireDir is strictly mounted read-only via --ro-bind-fd (never --bind or --bind-fd).
	joined := strings.Join(args, " ")
	wantWire := "--ro-bind-fd 6 /fari-wire --setenv FARI_WIRE /fari-wire"
	if !strings.Contains(joined, wantWire) {
		t.Fatalf("expected %q in sandbox args, got: %s", wantWire, joined)
	}
	if strings.Contains(joined, "--bind /fari-wire") || strings.Contains(joined, "--bind-fd 6 /fari-wire") {
		t.Fatalf("FARI_WIRE mount must never be writable: %s", joined)
	}
	if gotTarget := opened[2].Name(); gotTarget != wireDir {
		t.Fatalf("opened fari_wire fd target = %q, want %q", gotTarget, wireDir)
	}

	// Reject non-dir and workspace-overlapping paths fail-closed.
	regularFile := filepath.Join(parent, "wire.file")
	if err := os.WriteFile(regularFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, badDir := range []string{
		filepath.Join(parent, "missing"),
		regularFile,
		filepath.Join(wsDir, "inside"),
	} {
		if badDir == filepath.Join(wsDir, "inside") {
			_ = os.MkdirAll(badDir, 0o700)
		}
		badSpec := spec.Clone()
		badSpec.GoModCacheDir, badSpec.GoBuildCacheDir = "", ""
		badSpec.FariWireDir = badDir
		if _, files, err := appendSandboxExtraMountArgs(nil, badSpec, 0); err == nil {
			closeFiles(files)
			t.Fatalf("expected appendSandboxExtraMountArgs to reject %q", badDir)
		}
	}

	// In-workspace FARI_WIRE uses --setenv FARI_WIRE /workspace/... with 0 extra fds.
	wsSpec := Spec{
		Workspace:      wsDir,
		Command:        []string{"/usr/bin/go", "test", "."},
		MemoryBytes:    128 << 20,
		CPUPercent:     100,
		TimeoutSeconds: 30,
		Env:            map[string]string{"FARI_WIRE": "/workspace/wire"},
	}
	wsArgs := buildSandboxBaseArgs(wsSpec, "")
	wsArgs, wsOpened, err := appendSandboxExtraMountArgs(wsArgs, wsSpec, 1)
	if err != nil {
		t.Fatalf("in-workspace appendSandboxExtraMountArgs: %v", err)
	}
	closeFiles(wsOpened)
	if len(wsOpened) != 0 {
		t.Fatalf("expected 0 extra fds for in-workspace FARI_WIRE, got %d", len(wsOpened))
	}
	if !strings.Contains(strings.Join(wsArgs, " "), "--setenv FARI_WIRE /workspace/wire") {
		t.Fatalf("missing in-workspace FARI_WIRE setenv: %v", wsArgs)
	}

	// Reject canonical symlink overlaps between FariWireDir and GoBuildCacheDir / GoModCacheDir / workspace before mounting.
	cacheGroup := filepath.Join(parent, "cachegroup")
	groupedBuild := filepath.Join(cacheGroup, "build")
	buildSub := filepath.Join(buildDir, "sub")
	for _, d := range []string{groupedBuild, buildSub} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	wireToBuild := filepath.Join(parent, "wire-link-build")
	wireToBuildSub := filepath.Join(parent, "wire-link-build-sub")
	wireToCacheGroup := filepath.Join(parent, "wire-link-cachegroup")
	wireToMod := filepath.Join(parent, "wire-link-mod")
	buildToWire := filepath.Join(parent, "build-link-wire")
	wireToWS := filepath.Join(parent, "wire-link-ws")
	for link, target := range map[string]string{
		wireToBuild:      buildDir,
		wireToBuildSub:   buildSub,
		wireToCacheGroup: cacheGroup,
		wireToMod:        modDir,
		buildToWire:      wireDir,
		wireToWS:         wsDir,
	} {
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name     string
		modCache string
		bldCache string
		fariWire string
		wantSub  string
	}{
		{"wire_symlink_equals_build_cache", "", buildDir, wireToBuild, "canonically overlaps"},
		{"wire_symlink_inside_build_cache", "", buildDir, wireToBuildSub, "canonically overlaps"},
		{"wire_symlink_parent_of_build_cache", "", groupedBuild, wireToCacheGroup, "canonically overlaps"},
		{"build_symlink_equals_wire", "", buildToWire, wireDir, "canonically overlaps"},
		{"wire_symlink_equals_mod_cache", modDir, "", wireToMod, "canonically overlaps"},
		{"wire_symlink_equals_workspace", "", "", wireToWS, "overlaps workspace"},
	} {
		t.Run("canonical_overlap_"+tc.name, func(t *testing.T) {
			s := spec.Clone()
			s.GoModCacheDir = tc.modCache
			s.GoBuildCacheDir = tc.bldCache
			s.FariWireDir = tc.fariWire
			if err := s.Validate(); err != nil {
				t.Fatalf("expected lexical Spec.Validate to pass symlink alias fixture %s: %v", tc.name, err)
			}
			_, files, err := appendSandboxExtraMountArgs(nil, s, 0)
			if err == nil {
				closeFiles(files)
				t.Fatalf("expected appendSandboxExtraMountArgs to reject canonical overlap %s", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("expected error containing %q for %s, got %v", tc.wantSub, tc.name, err)
			}
		})
	}

	// Verify validateWorkspaceFariWireBinding rejects in-workspace symlinks into WriteDirs or escaping workspace.
	outDir := filepath.Join(wsDir, "out")
	outWire := filepath.Join(outDir, "wire")
	roWire := filepath.Join(wsDir, "wire")
	for _, d := range []string{outWire, roWire} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(outWire, filepath.Join(wsDir, "link-to-out")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(wireDir, filepath.Join(wsDir, "link-escape")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name      string
		writeDirs []string
		fariWire  string
		wantOK    bool
	}{
		{"symlink_into_write_dir", []string{"out"}, "/workspace/link-to-out", false},
		{"symlink_escapes_workspace", []string{"out"}, "/workspace/link-escape", false},
		{"disjoint_real_dir", []string{"out"}, "/workspace/wire", true},
		{"missing_dir", []string{"out"}, "/workspace/no-such-dir", false},
	} {
		t.Run("ws_wire_binding_"+tc.name, func(t *testing.T) {
			s := Spec{
				Workspace:      wsDir,
				Command:        []string{"/usr/bin/go", "test", "."},
				WriteDirs:      tc.writeDirs,
				MemoryBytes:    128 << 20,
				CPUPercent:     100,
				TimeoutSeconds: 30,
				Env:            map[string]string{"FARI_WIRE": tc.fariWire},
			}
			err := validateWorkspaceFariWireBinding(s)
			if tc.wantOK && err != nil {
				t.Fatalf("expected valid binding, got %v", err)
			}
			if !tc.wantOK && err == nil {
				t.Fatalf("expected rejection for %s", tc.name)
			}
		})
	}
}

func TestInterpretSandboxStatusSurfacesBoundedStderrOnNonZeroExit(t *testing.T) {
	// Exit 0 must stay completely clean even when stderr has noise.
	var noisyDiag boundedOutput
	_, _ = io.WriteString(&noisyDiag, "warning: harmless notice on stderr\n")
	if err := interpretSandboxStatus(strings.NewReader(`{"exit-code":0}`), nil, &noisyDiag); err != nil {
		t.Fatalf("exit 0 expected nil error, got %v", err)
	}

	// Exit 1 must surface bounded stderr diagnostic.
	var errDiag boundedOutput
	_, _ = io.WriteString(&errDiag, "package foo is not in std\n")
	err := interpretSandboxStatus(strings.NewReader(`{"exit-code":1}`), errors.New("exit status 1"), &errDiag)
	if err == nil || !strings.Contains(err.Error(), "exited with status 1") || !strings.Contains(err.Error(), "package foo is not in std") {
		t.Fatalf("expected non-zero exit error with stderr diagnostic, got %v", err)
	}

	// Huge stderr must remain bounded.
	var hugeDiag boundedOutput
	_, _ = io.WriteString(&hugeDiag, strings.Repeat("E", 4096))
	errHuge := interpretSandboxStatus(strings.NewReader(`{"exit-code":2}`), errors.New("exit status 2"), &hugeDiag)
	if errHuge == nil || !strings.Contains(errHuge.Error(), "exited with status 2") || !strings.Contains(errHuge.Error(), "...") || len(errHuge.Error()) >= 2048 {
		t.Fatalf("expected bounded huge stderr diagnostic, got err=%v len=%d", errHuge, len(errHuge.Error()))
	}

	// Empty stderr on exit 1 still reports exit status cleanly.
	var emptyDiag boundedOutput
	errEmpty := interpretSandboxStatus(strings.NewReader(`{"exit-code":1}`), errors.New("exit status 1"), &emptyDiag)
	if errEmpty == nil || errEmpty.Error() != "worker command exited with status 1" {
		t.Fatalf("unexpected empty-stderr exit error: %v", errEmpty)
	}
}
