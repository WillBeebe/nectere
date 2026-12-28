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
	"sync"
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

func TestWorkspaceLockReadOnlySharedVsExclusiveWrite(t *testing.T) {
	const helperEnv = "NECTERE_TEST_WS_LOCK_HELPER"
	if raw := os.Getenv(helperEnv); raw != "" {
		var req struct {
			Workspace string   `json:"workspace"`
			WriteDirs []string `json:"write_dirs,omitempty"`
		}
		if err := json.Unmarshal([]byte(raw), &req); err != nil {
			t.Fatal(err)
		}
		spec := Spec{
			Workspace:      req.Workspace,
			WriteDirs:      req.WriteDirs,
			Command:        []string{"/usr/bin/true"},
			MemoryBytes:    64 << 20,
			CPUPercent:     100,
			TimeoutSeconds: 10,
		}
		files, err := lockWorkspaceForSpec(spec)
		if err != nil {
			t.Fatalf("helper lockWorkspaceForSpec: %v", err)
		}
		defer closeFiles(files)
		_, _ = io.WriteString(os.Stdout, "LOCKED\n")
		_, _ = io.ReadAll(os.Stdin)
		return
	}

	// Ensure mixed runtime/temp env across parent and child processes does not split the lock namespace.
	t.Setenv("XDG_RUNTIME_DIR", filepath.Join(t.TempDir(), "xdg-parent"))
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "tmp-parent"))

	root := t.TempDir()
	ws := filepath.Join(root, "ws")
	sub := filepath.Join(ws, "sub")
	sib := filepath.Join(ws, "sib")
	out := filepath.Join(ws, "out")
	for _, dir := range []string{ws, sub, sib, out, filepath.Join(sub, "out")} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	roSpec := Spec{Workspace: ws, Command: []string{"/usr/bin/true"}, MemoryBytes: 64 << 20, CPUPercent: 100, TimeoutSeconds: 10}
	roChildSpec := Spec{Workspace: sub, Command: []string{"/usr/bin/true"}, MemoryBytes: 64 << 20, CPUPercent: 100, TimeoutSeconds: 10}
	roSibSpec := Spec{Workspace: sib, Command: []string{"/usr/bin/true"}, MemoryBytes: 64 << 20, CPUPercent: 100, TimeoutSeconds: 10}
	roScopes := []WorkspaceScope{{Kind: "directory", Path: ws, Access: "read"}}
	roScopedSpec := Spec{Workspace: ws, WorkspaceScopes: &roScopes, Command: []string{"/usr/bin/true"}, MemoryBytes: 64 << 20, CPUPercent: 100, TimeoutSeconds: 10}
	rwSpec := Spec{Workspace: ws, WriteDirs: []string{"out"}, Command: []string{"/usr/bin/true"}, MemoryBytes: 64 << 20, CPUPercent: 100, TimeoutSeconds: 10}
	rwChildSpec := Spec{Workspace: sub, WriteDirs: []string{"out"}, Command: []string{"/usr/bin/true"}, MemoryBytes: 64 << 20, CPUPercent: 100, TimeoutSeconds: 10}
	rwScopes := []WorkspaceScope{{Kind: "directory", Path: out, Access: "read_write"}}
	rwScopedSpec := Spec{Workspace: ws, WorkspaceScopes: &rwScopes, Command: []string{"/usr/bin/true"}, MemoryBytes: 64 << 20, CPUPercent: 100, TimeoutSeconds: 10}

	// 1. Concurrent read-only locks on the same workspace and child directory must all succeed.
	const nReaders = 6
	var wg sync.WaitGroup
	held := make([][]*os.File, nReaders)
	errs := make([]error, nReaders)
	ready := make(chan struct{})
	for i := 0; i < nReaders; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-ready
			spec := roSpec
			switch idx % 3 {
			case 1:
				spec = roChildSpec
			case 2:
				spec = roScopedSpec
			}
			held[idx], errs[idx] = lockWorkspaceForSpec(spec)
		}(i)
	}
	close(ready)
	wg.Wait()
	for i := range held {
		if errs[i] != nil {
			for _, f := range held {
				closeFiles(f)
			}
			t.Fatalf("concurrent read-only lock %d failed: %v", i, errs[i])
		}
	}

	// 2. While parent read-only locks are active, writable same-root AND writable child MUST be rejected.
	for _, tc := range []struct {
		name string
		spec Spec
	}{
		{"write_same_root", rwSpec},
		{"write_scoped", rwScopedSpec},
		{"write_child", rwChildSpec},
	} {
		if files, err := lockWorkspaceForSpec(tc.spec); err == nil {
			closeFiles(files)
			t.Fatalf("%s acquired lock while read-only shared locks were held", tc.name)
		}
	}
	for i := range held {
		closeFiles(held[i])
		held[i] = nil
	}

	// 3. Exclusive parent write lock rejects read-only same-root, read-only child, and write locks.
	rwFiles, err := lockWorkspaceForSpec(rwSpec)
	if err != nil {
		t.Fatalf("lockWorkspaceForSpec(rw): %v", err)
	}
	for _, tc := range []struct {
		name string
		spec Spec
	}{
		{"read_only_same_root", roSpec},
		{"read_only_child", roChildSpec},
		{"read_only_scoped", roScopedSpec},
		{"write_same_root", rwSpec},
		{"write_scoped", rwScopedSpec},
		{"write_child", rwChildSpec},
	} {
		if files, err := lockWorkspaceForSpec(tc.spec); err == nil {
			closeFiles(files)
			t.Fatalf("%s unexpectedly acquired lock against active writable root", tc.name)
		}
	}
	closeFiles(rwFiles)

	// 4. Child writer active -> parent reader MUST be rejected, while disjoint sibling reader succeeds.
	rwChildFiles, err := lockWorkspaceForSpec(rwChildSpec)
	if err != nil {
		t.Fatalf("lockWorkspaceForSpec(rwChild): %v", err)
	}
	if files, err := lockWorkspaceForSpec(roSpec); err == nil {
		closeFiles(files)
		t.Fatal("parent read-only lock succeeded while child writer held lock")
	}
	if files, err := lockWorkspaceForSpec(roScopedSpec); err == nil {
		closeFiles(files)
		t.Fatal("parent scoped read-only lock succeeded while child writer held lock")
	}
	sibFiles, err := lockWorkspaceForSpec(roSibSpec)
	if err != nil {
		closeFiles(rwChildFiles)
		t.Fatalf("disjoint sibling read-only lock failed while child writer active: %v", err)
	}
	closeFiles(sibFiles)
	closeFiles(rwChildFiles)

	// 5. Cross-process verification with mixed env (interactive XDG_RUNTIME_DIR set vs service XDG unset + distinct TMPDIR).
	buildHelperEnv := func(payload string, xdgDir, tmpDir string) []string {
		env := make([]string, 0, len(os.Environ())+3)
		for _, kv := range os.Environ() {
			if strings.HasPrefix(kv, "XDG_RUNTIME_DIR=") || strings.HasPrefix(kv, "TMPDIR=") || strings.HasPrefix(kv, helperEnv+"=") {
				continue
			}
			env = append(env, kv)
		}
		if xdgDir != "" {
			env = append(env, "XDG_RUNTIME_DIR="+xdgDir)
		}
		if tmpDir != "" {
			env = append(env, "TMPDIR="+tmpDir)
		}
		return append(env, helperEnv+"="+payload)
	}
	startHelper := func(targetWS string, writeDirs []string, xdgDir, tmpDir string) (*exec.Cmd, io.WriteCloser) {
		t.Helper()
		payload, _ := json.Marshal(struct {
			Workspace string   `json:"workspace"`
			WriteDirs []string `json:"write_dirs,omitempty"`
		}{Workspace: targetWS, WriteDirs: writeDirs})
		cmd := exec.Command(os.Args[0], "-test.run=^TestWorkspaceLockReadOnlySharedVsExclusiveWrite$")
		cmd.Env = buildHelperEnv(string(payload), xdgDir, tmpDir)
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, len("LOCKED\n"))
		if _, err := io.ReadFull(stdout, buf); err != nil || string(buf) != "LOCKED\n" {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			t.Fatalf("helper failed to report LOCKED: %q err=%v", string(buf), err)
		}
		return cmd, stdin
	}
	runLockAttemptHelper := func(targetWS string, writeDirs []string, xdgDir, tmpDir string) error {
		t.Helper()
		payload, _ := json.Marshal(struct {
			Workspace string   `json:"workspace"`
			WriteDirs []string `json:"write_dirs,omitempty"`
		}{Workspace: targetWS, WriteDirs: writeDirs})
		cmd := exec.Command(os.Args[0], "-test.run=^TestWorkspaceLockReadOnlySharedVsExclusiveWrite$")
		cmd.Env = buildHelperEnv(string(payload), xdgDir, tmpDir)
		cmd.Stdin = strings.NewReader("")
		return cmd.Run()
	}

	xdgHelper := filepath.Join(root, "xdg-helper")
	tmpHelper := filepath.Join(root, "tmp-helper")
	for _, d := range []string{xdgHelper, tmpHelper} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}

	// Order A: Subprocess with XDG_RUNTIME_DIR set holds parent read-only -> child writer with XDG unset MUST reject, reader with XDG unset MUST succeed.
	cmdParentRO, inParentRO := startHelper(ws, nil, xdgHelper, tmpHelper)
	if err := runLockAttemptHelper(sub, []string{"out"}, "", filepath.Join(root, "tmp-service")); err == nil {
		_ = inParentRO.Close()
		_ = cmdParentRO.Wait()
		t.Fatal("child writer (XDG unset) succeeded across processes against parent reader (XDG set)")
	}
	if err := runLockAttemptHelper(ws, nil, "", filepath.Join(root, "tmp-service")); err != nil {
		_ = inParentRO.Close()
		_ = cmdParentRO.Wait()
		t.Fatalf("cross-process shared reader (XDG unset) failed against parent reader (XDG set): %v", err)
	}
	_ = inParentRO.Close()
	if err := cmdParentRO.Wait(); err != nil {
		t.Fatalf("parent reader helper exited with %v", err)
	}

	// Order B: Subprocess with XDG unset holds child writer -> parent reader with XDG set MUST reject; after SIGKILL, stale claim is reaped.
	cmdChildRW, _ := startHelper(sub, []string{"out"}, "", filepath.Join(root, "tmp-service"))
	if err := runLockAttemptHelper(ws, nil, xdgHelper, tmpHelper); err == nil {
		_ = cmdChildRW.Process.Kill()
		_ = cmdChildRW.Wait()
		t.Fatal("parent reader (XDG set) succeeded across processes against child writer (XDG unset)")
	}
	_ = cmdChildRW.Process.Kill()
	_ = cmdChildRW.Wait()
	afterKillRO, err := lockWorkspaceForSpec(roSpec)
	if err != nil {
		t.Fatalf("parent reader failed to reap killed child writer claim: %v", err)
	}
	closeFiles(afterKillRO)

	// 6. Symlink traversal remains rejected for read-only locking.
	alias := filepath.Join(root, "ws-link")
	if err := os.Symlink(ws, alias); err != nil {
		t.Fatal(err)
	}
	roAlias := roSpec
	roAlias.Workspace = alias
	if files, err := lockWorkspaceForSpec(roAlias); err == nil {
		closeFiles(files)
		t.Fatal("read-only lock accepted symlink workspace")
	}
}

func TestWorkspaceIntentLockDirRejectsUnsafeModeAndSymlink(t *testing.T) {
	base := t.TempDir()

	// Unsafe 0755 directory must fail closed without chmodding existing permissions.
	unsafeDir := filepath.Join(base, "unsafe-755")
	if err := os.Mkdir(unsafeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(unsafeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if df, err := openWorkspaceIntentLockDirAt(unsafeDir); err == nil {
		_ = df.Close()
		t.Fatal("openWorkspaceIntentLockDirAt accepted unsafe 0755 directory")
	}
	if fi, err := os.Stat(unsafeDir); err != nil || fi.Mode().Perm() != 0o755 {
		t.Fatalf("openWorkspaceIntentLockDirAt mutated permissions on %q: perm=%v err=%v", unsafeDir, fi.Mode().Perm(), err)
	}

	// Symlink to a 0700 directory must fail closed.
	realDir := filepath.Join(base, "real-700")
	if err := os.Mkdir(realDir, 0o700); err != nil {
		t.Fatal(err)
	}
	linkDir := filepath.Join(base, "link-dir")
	if err := os.Symlink(realDir, linkDir); err != nil {
		t.Fatal(err)
	}
	if df, err := openWorkspaceIntentLockDirAt(linkDir); err == nil {
		_ = df.Close()
		t.Fatal("openWorkspaceIntentLockDirAt accepted symlink directory")
	}

	// Regular file at lock dir path must fail closed.
	regFile := filepath.Join(base, "regular-file")
	if err := os.WriteFile(regFile, []byte("x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if df, err := openWorkspaceIntentLockDirAt(regFile); err == nil {
		_ = df.Close()
		t.Fatal("openWorkspaceIntentLockDirAt accepted regular file")
	}

	// Valid 0700 directory owned by current uid opens cleanly.
	validDir := filepath.Join(base, "valid-700")
	df, err := openWorkspaceIntentLockDirAt(validDir)
	if err != nil {
		t.Fatalf("openWorkspaceIntentLockDirAt(valid): %v", err)
	}
	_ = df.Close()
}
