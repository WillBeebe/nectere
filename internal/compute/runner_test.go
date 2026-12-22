//go:build linux || darwin

package compute

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"golang.org/x/sys/unix"
)

const (
	testUnitA          = "nectere-lease-0123456789abcdef0123456789abcdef.service"
	testUnitB          = "nectere-lease-fedcba9876543210fedcba9876543210.service"
	testDetachLauncher = "--nectere-test-detach-launcher"
	testDetachDaemon   = "--nectere-test-detach-daemon"
	testLeaderlessPgrp = "--nectere-test-leaderless-pgrp"
	testSingleBeat     = "--nectere-test-single-heartbeat"
	testHoldAndSleep   = "--nectere-test-hold-and-sleep"
)

func init() {
	// Test-only subprocess modes for spawning real detached setsid() children
	// and leaderless process groups without depending on external interpreters.
	if len(os.Args) < 2 {
		return
	}
	switch os.Args[1] {
	case testDetachLauncher:
		// Args: --nectere-test-detach-launcher <mode:keep-fd-empty-env|close-fd-keep-env> <pidfile>
		if len(os.Args) != 4 {
			syscall.Exit(2)
		}
		mode, pidFile := os.Args[2], os.Args[3]
		cmd := exec.Command(os.Args[0], testDetachDaemon, mode, pidFile)
		cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		if mode == "keep-fd-empty-env" {
			// Pass inherited fd 3 (unit hold lock) through to the detached child
			// while wiping its environment so only the flock detects it.
			cmd.Env = []string{}
			cmd.ExtraFiles = []*os.File{os.NewFile(3, "inherited-hold")}
		} else {
			// Close inherited fd 3 before spawning the detached child so the hold
			// flock is NOT inherited and only kernel env scanning detects it.
			_ = unix.Close(3)
			cmd.Env = os.Environ()
		}
		if err := cmd.Start(); err != nil {
			syscall.Exit(3)
		}
		if err := os.WriteFile(pidFile, []byte(strconv.Itoa(cmd.Process.Pid)), 0600); err != nil {
			syscall.Exit(4)
		}
		syscall.Exit(0)

	case testDetachDaemon:
		// Args: --nectere-test-detach-daemon <mode> <pidfile>
		if len(os.Args) != 4 {
			syscall.Exit(2)
		}
		mode := os.Args[2]
		if mode == "keep-fd-empty-env" {
			// Replace with /bin/sleep using an empty environment while keeping fd 3 open.
			_ = unix.Exec("/bin/sleep", []string{"/bin/sleep", "30"}, []string{})
			syscall.Exit(5)
		}
		// Stay in this non-SIP test binary preserving HOME/TMPDIR environment,
		// with fd 3 already closed, so KERN_PROCARGS2 / /proc/pid/environ sees env.
		time.Sleep(30 * time.Second)
		syscall.Exit(0)

	case testLeaderlessPgrp:
		// Args: --nectere-test-leaderless-pgrp <pidfile>
		// Starts a child in the SAME process group and then exits immediately so
		// the process group becomes leaderless (leader PID dead, child alive in PGID).
		if len(os.Args) != 3 {
			syscall.Exit(2)
		}
		child := exec.Command("/bin/sleep", "30")
		if err := child.Start(); err != nil {
			syscall.Exit(3)
		}
		_ = os.WriteFile(os.Args[2], []byte(strconv.Itoa(child.Process.Pid)), 0600)
		syscall.Exit(0)

	case testSingleBeat:
		// Args: --nectere-test-single-heartbeat <file>
		// Single-process heartbeat loop (no forks) for testing NewRunner cancel/deadline.
		if len(os.Args) != 3 {
			syscall.Exit(2)
		}
		f, err := os.OpenFile(os.Args[2], os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
		if err != nil {
			syscall.Exit(3)
		}
		for {
			_, _ = f.WriteString("tick\n")
			time.Sleep(40 * time.Millisecond)
		}

	case testHoldAndSleep:
		// Args: --nectere-test-hold-and-sleep <holdfile> <readyfile>
		// Acquires a real shared flock on <holdfile> inside this worker process,
		// publishes its PID to <readyfile>, and stays alive until signaled.
		if len(os.Args) != 4 {
			syscall.Exit(2)
		}
		hf, err := os.OpenFile(os.Args[2], os.O_RDWR|os.O_CREATE, 0600)
		if err != nil {
			syscall.Exit(3)
		}
		if err := unix.Flock(int(hf.Fd()), unix.LOCK_SH); err != nil {
			syscall.Exit(4)
		}
		if err := os.WriteFile(os.Args[3], []byte(strconv.Itoa(os.Getpid())), 0600); err != nil {
			syscall.Exit(5)
		}
		time.Sleep(30 * time.Second)
		_ = hf.Close()
		syscall.Exit(0)
	}
}

func testWorkspace(t *testing.T) string {
	t.Helper()
	ws, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return ws
}

func testSpec(t *testing.T, cmd []string) leaseworker.Spec {
	t.Helper()
	return leaseworker.Spec{
		Workspace:      testWorkspace(t),
		Command:        cmd,
		MemoryBytes:    128 << 20,
		CPUPercent:     50,
		TimeoutSeconds: 15,
	}
}

func testDecision(spec leaseworker.Spec, isolation, unit string, expires time.Time) Decision {
	return Decision{
		State:   Running,
		Fence:   1,
		Unit:    unit,
		Expires: expires,
		Request: Request{
			Job: Job{
				Request: fabrica.ReserveRequest{
					RequestID:       "req-1",
					Owner:           "mac",
					CPUMilli:        int64(spec.CPUPercent) * 10,
					MemoryMiB:       spec.MemoryBytes >> 20,
					DurationSeconds: int64(spec.TimeoutSeconds),
				},
				TaskID:        strings.Repeat("a", 64),
				Generation:    1,
				Provider:      "provider",
				Profile:       "build",
				Isolation:     isolation,
				ProfileDigest: spec.Digest(spec.Workspace),
				Outputs:       []string{"out"},
				Deadline:      expires,
			},
		},
	}
}

func testCoopRunner(t *testing.T, spec leaseworker.Spec, stateDir string) Runner {
	t.Helper()
	if runtime.GOOS == "darwin" {
		r, err := NewRunner(spec, Cooperative, stateDir)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r, err := newUnrestrictedCooperativeRunner(spec, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestNewRunnerValidation(t *testing.T) {
	spec := testSpec(t, []string{"/bin/echo", "ok"})
	stateDir := t.TempDir()

	if _, err := NewRunner(leaseworker.Spec{}, Cooperative, stateDir); err == nil {
		t.Fatal("accepted empty spec")
	}
	if _, err := NewRunner(spec, "unknown-mode", stateDir); err == nil {
		t.Fatal("accepted unknown isolation mode")
	}
	if _, err := NewRunner(spec, Cooperative, ""); err == nil {
		t.Fatal("accepted empty stateDir for cooperative runner")
	}
	if _, err := NewRunner(spec, Cooperative, filepath.Join(spec.Workspace, "state")); err == nil {
		t.Fatal("accepted stateDir inside workspace")
	}
	if _, err := NewRunner(spec, Cooperative, filepath.Dir(spec.Workspace)); err == nil {
		t.Fatal("accepted stateDir enclosing workspace")
	}
	if runtime.GOOS != "linux" {
		if _, err := NewRunner(spec, Isolated, stateDir); err == nil {
			t.Fatalf("accepted %q on %s", Isolated, runtime.GOOS)
		}
	} else {
		if _, err := NewRunner(spec, Cooperative, stateDir); err == nil {
			t.Fatal("accepted unrestricted cooperative runner via NewRunner on Linux")
		}
	}
}

func TestRunnerRejectsInvalidDecisionsAndLimits(t *testing.T) {
	marker := "should-not-exist"
	spec := testSpec(t, []string{"/bin/sh", "-ec", "echo ran > " + marker})
	r := testCoopRunner(t, spec, t.TempDir())
	base := testDecision(spec, Cooperative, testUnitA, time.Now().Add(10*time.Second))

	cases := []struct {
		name   string
		mutate func(*Decision)
	}{
		{"state granted", func(d *Decision) { d.State = Granted }},
		{"state denied", func(d *Decision) { d.State = Denied }},
		{"state released", func(d *Decision) { d.State = Released }},
		{"zero fence", func(d *Decision) { d.Fence = 0 }},
		{"negative fence", func(d *Decision) { d.Fence = -1 }},
		{"invalid unit uppercase", func(d *Decision) { d.Unit = strings.ToUpper(testUnitA) }},
		{"invalid unit traversal", func(d *Decision) { d.Unit = "../escape.service" }},
		{"isolation mismatch", func(d *Decision) { d.Request.Job.Isolation = Isolated }},
		{"empty digest", func(d *Decision) { d.Request.Job.ProfileDigest = "" }},
		{"wrong digest", func(d *Decision) { d.Request.Job.ProfileDigest = strings.Repeat("0", 64) }},
		{"cpu mismatch", func(d *Decision) { d.Request.Job.Request.CPUMilli++ }},
		{"memory mismatch", func(d *Decision) { d.Request.Job.Request.MemoryMiB-- }},
		{"duration zero", func(d *Decision) { d.Request.Job.Request.DurationSeconds = 0 }},
		{"duration exceeds timeout", func(d *Decision) { d.Request.Job.Request.DurationSeconds = int64(spec.TimeoutSeconds) + 1 }},
		{"accelerators requested", func(d *Decision) {
			d.Request.Job.Request.Accelerators = []fabrica.AcceleratorRequirement{{Model: "gpu", Count: 1}}
		}},
		{"missing deadlines", func(d *Decision) { d.Expires = time.Time{}; d.Request.Job.Deadline = time.Time{} }},
		{"expired decision", func(d *Decision) { d.Expires = time.Now().Add(-time.Second) }},
		{"expired job deadline", func(d *Decision) { d.Request.Job.Deadline = time.Now().Add(-time.Second) }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := base
			tc.mutate(&d)
			if _, err := r.Run(context.Background(), d); err == nil {
				t.Fatalf("Run accepted %s", tc.name)
			}
			if _, err := os.Stat(filepath.Join(spec.Workspace, marker)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("command executed despite rejected decision %s", tc.name)
			}
		})
	}

	// Non-MiB-aligned spec memory must fail exact limit match.
	badSpec := spec
	badSpec.MemoryBytes = (128 << 20) + 1
	rBad := testCoopRunner(t, badSpec, t.TempDir())
	dBad := testDecision(badSpec, Cooperative, testUnitB, time.Now().Add(10*time.Second))
	if _, err := rBad.Run(context.Background(), dBad); err == nil {
		t.Fatal("accepted non-MiB-aligned memory_bytes")
	}

	// Already canceled context must not execute command.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := r.Run(canceled, base); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(spec.Workspace, marker)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("command executed with canceled context")
	}
}

func TestCooperativeRunnerSanitizedEnvAndWorkspace(t *testing.T) {
	t.Setenv("ANTHROPIC_API_KEY", "sk-ant-secret-do-not-leak")
	t.Setenv("NECTERE_TEST_SECRET", "top-secret-value")

	spec := testSpec(t, []string{"/bin/sh", "-ec", `pwd; exec /usr/bin/env`})
	stateDir := t.TempDir()
	r := testCoopRunner(t, spec, stateDir)
	d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(10*time.Second))
	out, err := r.Run(context.Background(), d)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	text := string(out)
	if strings.Contains(text, "sk-ant-secret-do-not-leak") || strings.Contains(text, "top-secret-value") {
		t.Fatalf("ambient secret leaked into cooperative env:\n%s", text)
	}
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if len(lines) < 6 {
		t.Fatalf("unexpected output:\n%s", text)
	}
	if lines[0] != spec.Workspace {
		t.Fatalf("working directory = %q, want %q", lines[0], spec.Workspace)
	}
	envMap := make(map[string]string)
	for _, line := range lines[1:] {
		k, v, ok := strings.Cut(line, "=")
		if ok {
			envMap[k] = v
		}
	}
	if envMap["PATH"] != "/usr/bin:/bin" || envMap["LANG"] != "C" || envMap["LC_ALL"] != "C" {
		t.Fatalf("unexpected sanitized env: %v", envMap)
	}
	home := envMap["HOME"]
	if home == "" || home != envMap["TMPDIR"] || !strings.HasPrefix(filepath.Base(home), coopTempPrefix) {
		t.Fatalf("expected isolated private temp HOME/TMPDIR, got %v", envMap)
	}
	if _, err := os.Stat(home); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("private temp dir %q was not cleaned up after Run", home)
	}
	if err := r.Stop(context.Background(), testUnitA); err != nil {
		t.Fatalf("Stop after completed Run failed: %v", err)
	}
}

func TestCooperativeRunnerBoundedOutput(t *testing.T) {
	// Emit > 64 KiB containing multi-byte UTF-8 characters so truncation must
	// both bound size and avoid splitting a UTF-8 rune.
	spec := testSpec(t, []string{"/bin/sh", "-ec", `i=0; while [ "$i" -lt 2500 ]; do printf '0123456789abcdef0123456789🪴\n'; i=$((i+1)); done`})
	r := testCoopRunner(t, spec, t.TempDir())
	d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(15*time.Second))
	out, err := r.Run(context.Background(), d)
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}
	if !bytes.HasSuffix(out, []byte("\n[output truncated]")) {
		t.Fatalf("expected truncated output suffix, got len=%d", len(out))
	}
	if len(out) > maxRunnerOutput+len("\n[output truncated]") {
		t.Fatalf("output exceeded bound: %d", len(out))
	}
}

func TestCooperativeRunnerCancelDeadlineAndOrphanCleanup(t *testing.T) {
	t.Run("cancel", func(t *testing.T) {
		spec := testSpec(t, []string{os.Args[0], testSingleBeat, "beats"})
		r := testCoopRunner(t, spec, t.TempDir())
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(15*time.Second))

		done := make(chan error, 1)
		go func() {
			_, err := r.Run(ctx, d)
			done <- err
			close(done)
		}()

		beats := filepath.Join(spec.Workspace, "beats")
		waitForFile(t, beats, done, 5*time.Second)
		cancel()

		err := <-done
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		assertFileStopsGrowing(t, beats, 250*time.Millisecond)
		if err := r.Stop(context.Background(), testUnitA); err != nil {
			t.Fatalf("Stop after cancel failed: %v", err)
		}
	})

	t.Run("deadline", func(t *testing.T) {
		spec := testSpec(t, []string{os.Args[0], testSingleBeat, "beats"})
		r := testCoopRunner(t, spec, t.TempDir())
		d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(400*time.Millisecond))
		_, err := r.Run(context.Background(), d)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
		beats := filepath.Join(spec.Workspace, "beats")
		if _, statErr := os.Stat(beats); statErr == nil {
			assertFileStopsGrowing(t, beats, 250*time.Millisecond)
		}
		if err := r.Stop(context.Background(), testUnitA); err != nil {
			t.Fatalf("Stop after deadline failed: %v", err)
		}
	})

	t.Run("normal_exit_kills_orphans", func(t *testing.T) {
		spec := testSpec(t, []string{"/bin/sh", "-ec", `(sleep 0.25; echo orphan > late) >/dev/null 2>&1 & echo done`})
		r, err := newUnrestrictedCooperativeRunner(spec, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(10*time.Second))
		out, err := r.Run(context.Background(), d)
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if strings.TrimSpace(string(out)) != "done" {
			t.Fatalf("unexpected stdout: %q", string(out))
		}
		time.Sleep(400 * time.Millisecond)
		if _, err := os.Stat(filepath.Join(spec.Workspace, "late")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("orphan background process survived normal exit and wrote file")
		}
	})

	t.Run("normal_exit_kills_orphans_inheriting_stdio", func(t *testing.T) {
		// Background orphan intentionally inherits stdout and stderr without
		// redirecting to /dev/null. Run must reap -pgid immediately on helper exit
		// rather than stalling for a WaitDelay window.
		spec := testSpec(t, []string{"/bin/sh", "-ec", `(sleep 0.25; echo orphan > late) & echo done`})
		r, err := newUnrestrictedCooperativeRunner(spec, t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(10*time.Second))
		start := time.Now()
		out, err := r.Run(context.Background(), d)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		if elapsed > 1500*time.Millisecond {
			t.Fatalf("Run stalled for %v waiting on orphan stdio instead of reaping immediately", elapsed)
		}
		if strings.TrimSpace(string(out)) != "done" {
			t.Fatalf("unexpected stdout: %q", string(out))
		}
		time.Sleep(400 * time.Millisecond)
		if _, err := os.Stat(filepath.Join(spec.Workspace, "late")); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("stdio-inheriting orphan background process survived normal exit and wrote file")
		}
	})
}

func TestCooperativeRunnerDetachedDescendants(t *testing.T) {
	t.Run("detached_keeps_hold_fd_with_empty_env_fails_closed", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "daemon.pid")
		spec := testSpec(t, []string{os.Args[0], testDetachLauncher, "keep-fd-empty-env", pidFile})
		stateDir := t.TempDir()
		r, err := newUnrestrictedCooperativeRunner(spec, stateDir)
		if err != nil {
			t.Fatal(err)
		}
		d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(15*time.Second))

		// Run MUST fail closed (detached child still holds inherited flock) and
		// leave durable state as "running".
		if _, err := r.Run(context.Background(), d); err == nil {
			t.Fatal("Run succeeded despite surviving detached setsid() child holding flock")
		} else if !strings.Contains(err.Error(), "flock") {
			t.Fatalf("expected flock detection error, got: %v", err)
		}
		pidBytes, err := os.ReadFile(pidFile)
		if err != nil {
			t.Fatalf("detached daemon did not write pidfile: %v", err)
		}
		daemonPID, err := strconv.Atoi(strings.TrimSpace(string(pidBytes)))
		if err != nil || daemonPID <= 1 {
			t.Fatalf("invalid detached daemon pid %q", string(pidBytes))
		}
		defer func() { _ = unix.Kill(daemonPID, unix.SIGKILL) }()

		// While the env-scrubbed detached child holds the flock, Stop MUST fail closed.
		stopCtx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		if err := r.Stop(stopCtx, testUnitA); err == nil {
			t.Fatal("Stop returned nil while detached setsid() child still held unit flock")
		}

		// Once the detached child actually exits, Stop MUST conclusively succeed.
		if err := unix.Kill(daemonPID, unix.SIGKILL); err != nil && !errors.Is(err, unix.ESRCH) {
			t.Fatal(err)
		}
		stopCtx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel2()
		if err := r.Stop(stopCtx2, testUnitA); err != nil {
			t.Fatalf("Stop failed after detached child exited: %v", err)
		}
	})

	t.Run("detached_closes_hold_fd_detected_and_killed_via_env", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "daemon.pid")
		spec := testSpec(t, []string{os.Args[0], testDetachLauncher, "close-fd-keep-env", pidFile})
		stateDir := t.TempDir()
		r, err := newUnrestrictedCooperativeRunner(spec, stateDir)
		if err != nil {
			t.Fatal(err)
		}
		d := testDecision(spec, Cooperative, testUnitB, time.Now().Add(15*time.Second))

		// Even though the detached child closed fd 3 (hold flock), Run MUST detect
		// it via kernel environment scanning (NOT flock) and fail closed.
		if _, err := r.Run(context.Background(), d); err == nil {
			t.Fatal("Run succeeded despite surviving detached setsid() child with unit env")
		} else if !strings.Contains(err.Error(), "unit environment") {
			t.Fatalf("expected kernel env-scan detection (not leaked flock), got: %v", err)
		}
		pidBytes, err := os.ReadFile(pidFile)
		if err != nil {
			t.Fatalf("detached daemon did not write pidfile: %v", err)
		}
		daemonPID, err := strconv.Atoi(strings.TrimSpace(string(pidBytes)))
		if err != nil || daemonPID <= 1 {
			t.Fatalf("invalid detached daemon pid %q", string(pidBytes))
		}
		defer func() { _ = unix.Kill(daemonPID, unix.SIGKILL) }()

		// Stop MUST authenticate the detached child via its unique temp-dir env,
		// kill it, verify ESRCH, and return nil.
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := r.Stop(stopCtx, testUnitB); err != nil {
			t.Fatalf("Stop failed to remediate env-tagged detached child: %v", err)
		}
		if err := unix.Kill(daemonPID, 0); !errors.Is(err, unix.ESRCH) {
			t.Fatalf("detached child pid %d survived Stop: %v", daemonPID, err)
		}
	})
}

func TestCooperativeRunnerRestartRecoveryKillsSurvivors(t *testing.T) {
	const helperEnv = "NECTERE_TEST_COOP_CRASH_HELPER"
	if payload := os.Getenv(helperEnv); payload != "" {
		var cfg struct {
			Spec     leaseworker.Spec `json:"spec"`
			StateDir string           `json:"state_dir"`
			Unit     string           `json:"unit"`
		}
		if err := json.Unmarshal([]byte(payload), &cfg); err != nil {
			t.Fatal(err)
		}
		r, err := newUnrestrictedCooperativeRunner(cfg.Spec, cfg.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		d := testDecision(cfg.Spec, Cooperative, cfg.Unit, time.Now().Add(30*time.Second))
		_, err = r.Run(context.Background(), d)
		t.Fatalf("helper Run returned before simulated crash: %v", err)
	}

	stateDir := t.TempDir()
	spec := testSpec(t, []string{"/bin/sh", "-ec", `(while :; do echo beat >> beats; sleep 0.05; done) & wait`})
	spec.TimeoutSeconds = 30
	payload, err := json.Marshal(struct {
		Spec     leaseworker.Spec `json:"spec"`
		StateDir string           `json:"state_dir"`
		Unit     string           `json:"unit"`
	}{
		Spec:     spec,
		StateDir: stateDir,
		Unit:     testUnitA,
	})
	if err != nil {
		t.Fatal(err)
	}

	helper := exec.Command(os.Args[0], "-test.run=^TestCooperativeRunnerRestartRecoveryKillsSurvivors$")
	helper.Env = append(os.Environ(), helperEnv+"="+string(payload))
	var helperOut bytes.Buffer
	helper.Stdout, helper.Stderr = &helperOut, &helperOut
	if err := helper.Start(); err != nil {
		t.Fatal(err)
	}
	helperDone := make(chan error, 1)
	go func() {
		helperDone <- helper.Wait()
		close(helperDone)
	}()
	defer func() {
		_ = helper.Process.Kill()
	}()

	beats := filepath.Join(spec.Workspace, "beats")
	waitForFile(t, beats, helperDone, 8*time.Second)

	recPath := filepath.Join(stateDir, testUnitA+".json")
	var rec unitRecord
	raw, err := os.ReadFile(recPath)
	if err != nil {
		t.Fatalf("missing durable state file before crash: %v", err)
	}
	if err := json.Unmarshal(raw, &rec); err != nil || rec.State != coopStateRunning || rec.PGID <= 1 {
		t.Fatalf("unexpected durable state before crash: %s (%v)", raw, err)
	}

	// Simulate sudden provider crash (SIGKILL) while worker + grandchild are active.
	if err := helper.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-helperDone

	// Confirm the worker process group actually survived the provider crash.
	if err := unix.Kill(-rec.PGID, 0); err != nil {
		t.Fatalf("expected worker pgid %d to survive provider crash, got %v", rec.PGID, err)
	}

	// Construct a brand-new Runner after "restart" and invoke Stop.
	restarted, err := newUnrestrictedCooperativeRunner(spec, stateDir)
	if err != nil {
		t.Fatal(err)
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := restarted.Stop(stopCtx, testUnitA); err != nil {
		t.Fatalf("post-restart Stop failed: %v", err)
	}

	// Conclusively verify zero survivors in the process group and stopped heartbeats.
	if err := unix.Kill(-rec.PGID, 0); !errors.Is(err, unix.ESRCH) {
		t.Fatalf("worker pgid %d still alive after Stop: %v", rec.PGID, err)
	}
	assertFileStopsGrowing(t, beats, 250*time.Millisecond)

	// Durable state must now be stopped and subsequent Stop must be idempotent.
	raw, err = os.ReadFile(recPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &rec); err != nil || rec.State != coopStateStopped {
		t.Fatalf("expected stopped state after Stop, got %s", raw)
	}
	if err := restarted.Stop(context.Background(), testUnitA); err != nil {
		t.Fatalf("idempotent second Stop failed: %v", err)
	}
}

func TestCooperativeRunnerMissingRecordFailsClosedAndBlocksDuplicateRuns(t *testing.T) {
	spec := testSpec(t, []string{"/bin/sh", "-ec", `echo ran >> runs`})
	stateDir := t.TempDir()
	r := testCoopRunner(t, spec, stateDir)

	// Missing tracking record after a crash MUST fail closed (never write a
	// tombstone or return nil without verifying no surviving workers).
	if err := r.Stop(context.Background(), testUnitA); err == nil {
		t.Fatal("Stop returned nil on missing durable tracking record")
	}
	if _, err := os.Stat(filepath.Join(stateDir, testUnitA+".json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("Stop fabricated a tracking file for a missing record")
	}

	// Valid unit runs once; duplicate Run with same unit MUST fail closed.
	dB := testDecision(spec, Cooperative, testUnitB, time.Now().Add(10*time.Second))
	if _, err := r.Run(context.Background(), dB); err != nil {
		t.Fatalf("first Run failed: %v", err)
	}
	if _, err := r.Run(context.Background(), dB); err == nil {
		t.Fatal("duplicate Run with same unit succeeded")
	}
	data, err := os.ReadFile(filepath.Join(spec.Workspace, "runs"))
	if err != nil || strings.TrimSpace(string(data)) != "ran" {
		t.Fatalf("expected exactly one execution, got %q (%v)", string(data), err)
	}
}

func TestCooperativeRunnerStopFailsClosedOnAmbiguity(t *testing.T) {
	spec := testSpec(t, []string{"/bin/echo", "ok"})
	stateDir := t.TempDir()
	r := testCoopRunner(t, spec, stateDir)
	bootID, err := hostBootID()
	if err != nil {
		t.Fatal(err)
	}
	priorBootID := "01234567-89ab-4cde-8f01-23456789abcd"
	if strings.EqualFold(priorBootID, bootID) {
		priorBootID = "fedcba98-7654-4321-89ab-cdef01234567"
	}

	t.Run("corrupted_json", func(t *testing.T) {
		u := "nectere-lease-11111111111111111111111111111111.service"
		if err := os.WriteFile(filepath.Join(stateDir, u+".json"), []byte("{not json"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := r.Stop(context.Background(), u); err == nil {
			t.Fatal("Stop returned nil on corrupted state file")
		}
	})

	t.Run("pending_from_crashed_parent", func(t *testing.T) {
		u := "nectere-lease-22222222222222222222222222222222.service"
		rec := unitRecord{
			Version:   coopStateVersion,
			Unit:      u,
			State:     coopStatePending,
			BootID:    bootID,
			ParentPID: 999999,
		}
		if err := writeRecordExclusive(filepath.Join(stateDir, u+".json"), rec); err != nil {
			t.Fatal(err)
		}
		if err := r.Stop(context.Background(), u); err == nil {
			t.Fatal("Stop returned nil on ambiguous pending state")
		}
	})

	t.Run("leaderless_recycled_pgrp_refuses_to_signal", func(t *testing.T) {
		pidFile := filepath.Join(t.TempDir(), "child.pid")
		leader := exec.Command(os.Args[0], testLeaderlessPgrp, pidFile)
		leader.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := leader.Start(); err != nil {
			t.Fatal(err)
		}
		pgid := leader.Process.Pid
		if err := leader.Wait(); err != nil {
			t.Fatal(err)
		}
		pidBytes, err := os.ReadFile(pidFile)
		if err != nil {
			t.Fatal(err)
		}
		childPID, err := strconv.Atoi(strings.TrimSpace(string(pidBytes)))
		if err != nil || childPID <= 1 {
			t.Fatalf("invalid child pid %q", string(pidBytes))
		}
		defer func() { _ = unix.Kill(childPID, unix.SIGKILL) }()

		// Record points at the leaderless PGID with a start time earlier than the
		// child; because the recorded leader PID is absent, Stop MUST fail closed
		// without signaling the unauthenticated group.
		uLeaderless := "nectere-lease-55555555555555555555555555555555.service"
		childStart, err := hostProcessStartTime(childPID)
		if err != nil {
			t.Fatal(err)
		}
		rec := unitRecord{
			Version:       coopStateVersion,
			Unit:          uLeaderless,
			State:         coopStateRunning,
			BootID:        bootID,
			PID:           pgid,
			PGID:          pgid,
			StartRecorded: true,
			StartSec:      childStart.Sec - 5,
			StartUsec:     childStart.Usec,
			TempDir:       filepath.Join(os.TempDir(), coopTempPrefix+"leaderless"),
		}
		if err := writeRecordExclusive(filepath.Join(stateDir, uLeaderless+".json"), rec); err != nil {
			t.Fatal(err)
		}
		if err := r.Stop(context.Background(), uLeaderless); err == nil {
			t.Fatal("Stop returned nil or signaled unauthenticated leaderless process group")
		}
		if err := unix.Kill(childPID, 0); err != nil {
			t.Fatalf("Stop killed process in unauthenticated leaderless group: %v", err)
		}
	})

	t.Run("pid_reuse_refuses_to_kill_unrelated_process", func(t *testing.T) {
		unrelated := exec.Command("/bin/sleep", "30")
		unrelated.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := unrelated.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = unix.Kill(-unrelated.Process.Pid, unix.SIGKILL)
			_ = unrelated.Wait()
		}()

		realStart, err := hostProcessStartTime(unrelated.Process.Pid)
		if err != nil {
			t.Fatal(err)
		}

		// Write a running record pointing at unrelated's PID/PGID, but with a
		// mismatched start time to simulate PID reuse after restart.
		uMismatch := "nectere-lease-33333333333333333333333333333333.service"
		rec := unitRecord{
			Version:       coopStateVersion,
			Unit:          uMismatch,
			State:         coopStateRunning,
			BootID:        bootID,
			PID:           unrelated.Process.Pid,
			PGID:          unrelated.Process.Pid,
			StartRecorded: true,
			StartSec:      realStart.Sec - 10,
			StartUsec:     realStart.Usec,
			TempDir:       filepath.Join(os.TempDir(), coopTempPrefix+"mismatch"),
		}
		if err := writeRecordExclusive(filepath.Join(stateDir, uMismatch+".json"), rec); err != nil {
			t.Fatal(err)
		}
		if err := r.Stop(context.Background(), uMismatch); err == nil {
			t.Fatal("Stop returned nil despite PID/start-time mismatch")
		}
		// Unrelated process MUST still be alive!
		if err := unix.Kill(unrelated.Process.Pid, 0); err != nil {
			t.Fatalf("Stop killed unrelated process on PID mismatch: %v", err)
		}

		// With a different valid canonical BootID (host rebooted), Stop returns
		// nil and still leaves the unrelated process untouched.
		uReboot := "nectere-lease-44444444444444444444444444444444.service"
		rec.Unit = uReboot
		rec.BootID = priorBootID
		if err := writeRecordExclusive(filepath.Join(stateDir, uReboot+".json"), rec); err != nil {
			t.Fatal(err)
		}
		if err := r.Stop(context.Background(), uReboot); err != nil {
			t.Fatalf("Stop failed for prior-boot unit: %v", err)
		}
		if err := unix.Kill(unrelated.Process.Pid, 0); err != nil {
			t.Fatalf("Stop killed unrelated process across boot boundary: %v", err)
		}
	})

	t.Run("missing_json_with_live_hold_retry_run_and_stop_fail_closed", func(t *testing.T) {
		uLiveHold := "nectere-lease-88888888888888888888888888888888.service"
		holdPath := filepath.Join(stateDir, uLiveHold+".hold")
		recPath := filepath.Join(stateDir, uLiveHold+".json")
		readyFile := filepath.Join(t.TempDir(), "ready.pid")

		worker := exec.Command(os.Args[0], testHoldAndSleep, holdPath, readyFile)
		worker.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := worker.Start(); err != nil {
			t.Fatal(err)
		}
		workerDone := make(chan error, 1)
		go func() {
			workerDone <- worker.Wait()
			close(workerDone)
		}()
		defer func() {
			_ = unix.Kill(-worker.Process.Pid, unix.SIGKILL)
			<-workerDone
		}()
		waitForFile(t, readyFile, workerDone, 5*time.Second)

		// Simulate lost JSON record while the surviving worker still holds .hold.
		// Retried Run MUST fail closed without creating a "stopped" record or unlinking .hold.
		d := testDecision(spec, Cooperative, uLiveHold, time.Now().Add(10*time.Second))
		if _, err := r.Run(context.Background(), d); err == nil {
			t.Fatal("retried Run succeeded despite existing live .hold file")
		}
		if _, err := os.Stat(recPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("retried Run created %s on hold EEXIST (must preserve ambiguity)", recPath)
		}
		if _, err := os.Stat(holdPath); err != nil {
			t.Fatalf("retried Run removed live hold file: %v", err)
		}

		// Subsequent Stop MUST fail closed, preserve .hold, and leave the worker untouched.
		if err := r.Stop(context.Background(), uLiveHold); err == nil {
			t.Fatal("Stop returned nil with missing record and live .hold lock")
		}
		if _, err := os.Stat(holdPath); err != nil {
			t.Fatalf("Stop unlinked live hold file: %v", err)
		}
		if err := unix.Kill(worker.Process.Pid, 0); err != nil {
			t.Fatalf("surviving worker not alive after fail-closed Stop: %v", err)
		}
	})

	t.Run("case_only_boot_id_difference_does_not_skip_live_worker", func(t *testing.T) {
		flippedBootID := strings.ToLower(bootID)
		if flippedBootID == bootID {
			flippedBootID = strings.ToUpper(bootID)
		}
		if flippedBootID == bootID {
			t.Skip("host boot_id contains no hex letters to flip case")
		}

		// Sub-case 1: Case-flipped BootID with matching live worker must NOT take
		// the reboot shortcut; it must authenticate and kill the live worker.
		uCaseLive := "nectere-lease-99999999999999999999999999999999.service"
		holdLive := filepath.Join(stateDir, uCaseLive+".hold")
		readyLive := filepath.Join(t.TempDir(), "live.pid")
		worker := exec.Command(os.Args[0], testHoldAndSleep, holdLive, readyLive)
		worker.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := worker.Start(); err != nil {
			t.Fatal(err)
		}
		workerDone := make(chan error, 1)
		go func() {
			workerDone <- worker.Wait()
			close(workerDone)
		}()
		defer func() {
			_ = unix.Kill(-worker.Process.Pid, unix.SIGKILL)
			<-workerDone
		}()
		waitForFile(t, readyLive, workerDone, 5*time.Second)

		wStart, err := hostProcessStartTime(worker.Process.Pid)
		if err != nil {
			t.Fatal(err)
		}
		recLive := unitRecord{
			Version:       coopStateVersion,
			Unit:          uCaseLive,
			State:         coopStateRunning,
			BootID:        flippedBootID,
			PID:           worker.Process.Pid,
			PGID:          worker.Process.Pid,
			StartRecorded: true,
			StartSec:      wStart.Sec,
			StartUsec:     wStart.Usec,
			TempDir:       filepath.Join(os.TempDir(), coopTempPrefix+"caselive"),
		}
		if err := writeRecordExclusive(filepath.Join(stateDir, uCaseLive+".json"), recLive); err != nil {
			t.Fatal(err)
		}
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := r.Stop(stopCtx, uCaseLive); err != nil {
			t.Fatalf("Stop failed for case-flipped same-boot live worker: %v", err)
		}
		if err := unix.Kill(worker.Process.Pid, 0); !errors.Is(err, unix.ESRCH) {
			t.Fatalf("Stop took reboot shortcut on case-only boot_id difference: worker pid %d still alive (%v)", worker.Process.Pid, err)
		}

		// Sub-case 2: Case-flipped BootID with mismatched start time pointing at
		// an unrelated live process must fail closed (not take reboot shortcut)
		// and leave the unrelated process alive.
		uCaseMismatch := "nectere-lease-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.service"
		unrelated := exec.Command("/bin/sleep", "30")
		unrelated.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := unrelated.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() {
			_ = unix.Kill(-unrelated.Process.Pid, unix.SIGKILL)
			_ = unrelated.Wait()
		}()
		uStart, err := hostProcessStartTime(unrelated.Process.Pid)
		if err != nil {
			t.Fatal(err)
		}
		recMis := unitRecord{
			Version:       coopStateVersion,
			Unit:          uCaseMismatch,
			State:         coopStateRunning,
			BootID:        flippedBootID,
			PID:           unrelated.Process.Pid,
			PGID:          unrelated.Process.Pid,
			StartRecorded: true,
			StartSec:      uStart.Sec - 10,
			StartUsec:     uStart.Usec,
			TempDir:       filepath.Join(os.TempDir(), coopTempPrefix+"casemis"),
		}
		if err := writeRecordExclusive(filepath.Join(stateDir, uCaseMismatch+".json"), recMis); err != nil {
			t.Fatal(err)
		}
		if err := r.Stop(context.Background(), uCaseMismatch); err == nil {
			t.Fatal("Stop took reboot shortcut on case-only boot_id mismatch")
		}
		if err := unix.Kill(unrelated.Process.Pid, 0); err != nil {
			t.Fatalf("Stop killed unrelated process on case-flipped boot_id mismatch: %v", err)
		}
	})

	t.Run("damaged_boot_id_and_checksum_mismatch_with_surviving_worker_fail_closed", func(t *testing.T) {
		// Case 1: Malformed boot_id (non-UUID), even with recomputed digest, while
		// the surviving worker subprocess itself holds the .hold lock, must NOT
		// take the reboot shortcut and must preserve tracking, lock, and liveness.
		uBadBoot := "nectere-lease-66666666666666666666666666666666.service"
		holdBad := filepath.Join(stateDir, uBadBoot+".hold")
		readyBad := filepath.Join(t.TempDir(), "bad.pid")
		survivor1 := exec.Command(os.Args[0], testHoldAndSleep, holdBad, readyBad)
		survivor1.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := survivor1.Start(); err != nil {
			t.Fatal(err)
		}
		surv1Done := make(chan error, 1)
		go func() {
			surv1Done <- survivor1.Wait()
			close(surv1Done)
		}()
		defer func() {
			_ = unix.Kill(-survivor1.Process.Pid, unix.SIGKILL)
			<-surv1Done
		}()
		waitForFile(t, readyBad, surv1Done, 5*time.Second)

		surv1Start, err := hostProcessStartTime(survivor1.Process.Pid)
		if err != nil {
			t.Fatal(err)
		}
		recBad := unitRecord{
			Version:       coopStateVersion,
			Unit:          uBadBoot,
			State:         coopStateRunning,
			BootID:        "corrupted-boot-id-not-uuid",
			PID:           survivor1.Process.Pid,
			PGID:          survivor1.Process.Pid,
			StartRecorded: true,
			StartSec:      surv1Start.Sec,
			StartUsec:     surv1Start.Usec,
			TempDir:       filepath.Join(os.TempDir(), coopTempPrefix+"badboot"),
		}
		badPath := filepath.Join(stateDir, uBadBoot+".json")
		if err := writeRecordExclusive(badPath, recBad); err != nil {
			t.Fatal(err)
		}
		if err := r.Stop(context.Background(), uBadBoot); err == nil {
			t.Fatal("Stop took reboot shortcut on malformed boot_id with surviving worker")
		}
		raw, err := os.ReadFile(badPath)
		if err != nil {
			t.Fatalf("Stop removed tracking record on malformed boot_id: %v", err)
		}
		var check unitRecord
		if err := json.Unmarshal(raw, &check); err != nil || check.State != coopStateRunning {
			t.Fatalf("Stop mutated record state on malformed boot_id: %s", raw)
		}
		if _, err := os.Stat(holdBad); err != nil {
			t.Fatalf("Stop removed hold file on malformed boot_id: %v", err)
		}
		if err := unix.Kill(survivor1.Process.Pid, 0); err != nil {
			t.Fatalf("surviving worker 1 not alive after fail-closed Stop: %v", err)
		}

		// Case 2: Valid running record whose boot_id was mutated on disk to another
		// valid UUID without matching SHA-256 digest, while a real surviving worker
		// holds the .hold lock, must fail closed and preserve record, lock, and liveness.
		uTamper := "nectere-lease-77777777777777777777777777777777.service"
		holdTamper := filepath.Join(stateDir, uTamper+".hold")
		readyTamper := filepath.Join(t.TempDir(), "tamper.pid")
		survivor2 := exec.Command(os.Args[0], testHoldAndSleep, holdTamper, readyTamper)
		survivor2.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := survivor2.Start(); err != nil {
			t.Fatal(err)
		}
		surv2Done := make(chan error, 1)
		go func() {
			surv2Done <- survivor2.Wait()
			close(surv2Done)
		}()
		defer func() {
			_ = unix.Kill(-survivor2.Process.Pid, unix.SIGKILL)
			<-surv2Done
		}()
		waitForFile(t, readyTamper, surv2Done, 5*time.Second)

		surv2Start, err := hostProcessStartTime(survivor2.Process.Pid)
		if err != nil {
			t.Fatal(err)
		}
		recGood := unitRecord{
			Version:       coopStateVersion,
			Unit:          uTamper,
			State:         coopStateRunning,
			BootID:        bootID,
			PID:           survivor2.Process.Pid,
			PGID:          survivor2.Process.Pid,
			StartRecorded: true,
			StartSec:      surv2Start.Sec,
			StartUsec:     surv2Start.Usec,
			TempDir:       filepath.Join(os.TempDir(), coopTempPrefix+"tamper"),
		}
		tamperPath := filepath.Join(stateDir, uTamper+".json")
		if err := writeRecordExclusive(tamperPath, recGood); err != nil {
			t.Fatal(err)
		}
		origBytes, err := os.ReadFile(tamperPath)
		if err != nil {
			t.Fatal(err)
		}
		tamperedBytes := bytes.Replace(origBytes, []byte(bootID), []byte(priorBootID), 1)
		if bytes.Equal(origBytes, tamperedBytes) {
			t.Fatal("failed to tamper boot_id in serialized record")
		}
		if err := os.WriteFile(tamperPath, tamperedBytes, 0600); err != nil {
			t.Fatal(err)
		}
		if err := r.Stop(context.Background(), uTamper); err == nil {
			t.Fatal("Stop accepted record with tampered boot_id / mismatched checksum")
		}
		if _, err := os.Stat(holdTamper); err != nil {
			t.Fatalf("Stop removed hold file on checksum mismatch: %v", err)
		}
		if err := unix.Kill(survivor2.Process.Pid, 0); err != nil {
			t.Fatalf("surviving worker 2 not alive after fail-closed Stop: %v", err)
		}
	})
}

func waitForFile(t *testing.T, path string, done <-chan error, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if info, err := os.Stat(path); err == nil && info.Size() > 0 {
			return
		}
		select {
		case err := <-done:
			t.Fatalf("worker exited before writing %s: %v", path, err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatalf("timed out waiting for %s", path)
}

func assertFileStopsGrowing(t *testing.T, path string, window time.Duration) {
	t.Helper()
	before, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	time.Sleep(window)
	after, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s after wait: %v", path, err)
	}
	if before.Size() != after.Size() {
		t.Fatalf("file %s kept growing after stop (%d -> %d)", path, before.Size(), after.Size())
	}
}

func TestCooperativeRunnerStopPreservesHoldOnPersistFailureAndRecovers(t *testing.T) {
	spec := testSpec(t, []string{"/bin/echo", "ok"})
	bootID, err := hostBootID()
	if err != nil {
		t.Fatal(err)
	}

	spawnReapedPID := func(t *testing.T) int {
		t.Helper()
		dead := exec.Command("/usr/bin/true")
		dead.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := dead.Start(); err != nil {
			t.Fatal(err)
		}
		deadPID := dead.Process.Pid
		if err := dead.Wait(); err != nil {
			t.Fatal(err)
		}
		return deadPID
	}

	t.Run("rename_failure_preserves_hold_on_writable_dir_and_recovers", func(t *testing.T) {
		stateDir := t.TempDir()
		r, err := newUnrestrictedCooperativeRunner(spec, stateDir)
		if err != nil {
			t.Fatal(err)
		}
		u := "nectere-lease-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.service"
		holdPath := filepath.Join(stateDir, u+".hold")
		recPath := filepath.Join(stateDir, u+".json")
		deadPID := spawnReapedPID(t)

		if err := os.WriteFile(holdPath, nil, 0600); err != nil {
			t.Fatal(err)
		}
		rec := unitRecord{
			Version:       coopStateVersion,
			Unit:          u,
			State:         coopStateRunning,
			BootID:        bootID,
			PID:           deadPID,
			PGID:          deadPID,
			StartRecorded: true,
			StartSec:      1,
			TempDir:       filepath.Join(os.TempDir(), coopTempPrefix+"renamefail"),
		}
		if err := writeRecordExclusive(recPath, rec); err != nil {
			t.Fatal(err)
		}

		// stateDir remains fully writable (0700) so os.Remove(holdPath) WOULD
		// succeed if Stop attempted unlink-first. Inject a rename failure only.
		r.renameFn = func(oldpath, newpath string) error {
			return errors.New("injected rename failure")
		}
		if err := r.Stop(context.Background(), u); err == nil {
			t.Fatal("Stop returned nil despite rename failure")
		}
		if _, err := os.Stat(holdPath); err != nil {
			t.Fatalf(".hold was unlinked before stopped record rename succeeded: %v", err)
		}
		raw, err := os.ReadFile(recPath)
		if err != nil {
			t.Fatal(err)
		}
		var still unitRecord
		if err := json.Unmarshal(raw, &still); err != nil || still.State != coopStateRunning {
			t.Fatalf("expected record to remain running after rename failure, got %s", raw)
		}

		// Clear fault and verify Stop persists stopped, syncs both rename and
		// hold removal, and unlinks .hold cleanly.
		r.renameFn = os.Rename
		syncCalls := 0
		r.syncDirFn = func(dir string) error {
			syncCalls++
			return syncDir(dir)
		}
		if err := r.Stop(context.Background(), u); err != nil {
			t.Fatalf("retry Stop after rename failure failed: %v", err)
		}
		if syncCalls < 2 {
			t.Fatalf("expected >=2 syncDir calls (stopped rename + hold removal), got %d", syncCalls)
		}
		if _, err := os.Stat(holdPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected .hold to be removed after successful Stop, got %v", err)
		}
		raw, err = os.ReadFile(recPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &still); err != nil || still.State != coopStateStopped {
			t.Fatalf("expected stopped state after retry Stop, got %s", raw)
		}
	})

	t.Run("sync_dir_failure_after_rename_preserves_hold_and_retries_sync_before_unlink", func(t *testing.T) {
		stateDir := t.TempDir()
		r, err := newUnrestrictedCooperativeRunner(spec, stateDir)
		if err != nil {
			t.Fatal(err)
		}
		u := "nectere-lease-dddddddddddddddddddddddddddddddd.service"
		holdPath := filepath.Join(stateDir, u+".hold")
		recPath := filepath.Join(stateDir, u+".json")
		deadPID := spawnReapedPID(t)

		if err := os.WriteFile(holdPath, nil, 0600); err != nil {
			t.Fatal(err)
		}
		rec := unitRecord{
			Version:       coopStateVersion,
			Unit:          u,
			State:         coopStateRunning,
			BootID:        bootID,
			PID:           deadPID,
			PGID:          deadPID,
			StartRecorded: true,
			StartSec:      1,
			TempDir:       filepath.Join(os.TempDir(), coopTempPrefix+"syncfail"),
		}
		if err := writeRecordExclusive(recPath, rec); err != nil {
			t.Fatal(err)
		}

		// Fail syncDir AFTER rename of State="stopped".
		r.syncDirFn = func(string) error {
			return errors.New("injected post-rename syncDir failure")
		}
		if err := r.Stop(context.Background(), u); err == nil {
			t.Fatal("Stop returned nil despite post-rename syncDir failure")
		}
		raw, err := os.ReadFile(recPath)
		if err != nil {
			t.Fatal(err)
		}
		var recAfter unitRecord
		if err := json.Unmarshal(raw, &recAfter); err != nil || recAfter.State != coopStateStopped {
			t.Fatalf("expected stopped record visible after rename, got %s", raw)
		}
		if _, err := os.Stat(holdPath); err != nil {
			t.Fatalf(".hold was unlinked despite post-rename syncDir failure: %v", err)
		}

		// Subsequent Stop sees State="stopped" but MUST retry syncDir before
		// unlinking .hold; while syncDir still fails, .hold MUST remain.
		if err := r.Stop(context.Background(), u); err == nil {
			t.Fatal("Stop on stopped record returned nil while syncDir still failed")
		}
		if _, err := os.Stat(holdPath); err != nil {
			t.Fatalf("Stop unlinked leftover .hold without durable syncDir: %v", err)
		}

		// Allow pre-unlink syncDir to succeed, but fail post-unlink syncDir.
		// Stop MUST NOT return nil until the removal itself is directory-synced.
		calls := 0
		r.syncDirFn = func(dir string) error {
			calls++
			if calls == 1 {
				return syncDir(dir)
			}
			return errors.New("injected post-unlink syncDir failure")
		}
		if err := r.Stop(context.Background(), u); err == nil {
			t.Fatal("Stop returned nil despite post-unlink syncDir failure")
		}
		if _, err := os.Stat(holdPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected .hold unlinked after pre-unlink syncDir succeeded, got %v", err)
		}

		// Once syncDir recovers, Stop on the already-stopped record MUST sync
		// the directory before returning nil.
		finalSyncs := 0
		r.syncDirFn = func(dir string) error {
			finalSyncs++
			return syncDir(dir)
		}
		if err := r.Stop(context.Background(), u); err != nil {
			t.Fatalf("final retry Stop failed after syncDir recovered: %v", err)
		}
		if finalSyncs == 0 {
			t.Fatal("Stop on already-stopped record returned nil without calling syncDir")
		}
	})

	t.Run("pending_record_sync_dir_failure_preserves_hold_and_recovers_durably", func(t *testing.T) {
		for _, persistentFault := range []bool{true, false} {
			name := "transient_sync_failure"
			u := "nectere-lease-eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee.service"
			if persistentFault {
				name = "persistent_sync_failure"
				u = "nectere-lease-ffffffffffffffffffffffffffffffff.service"
			}
			t.Run(name, func(t *testing.T) {
				stateDir := t.TempDir()
				marker := filepath.Join(t.TempDir(), "should_not_run")
				runSpec := testSpec(t, []string{"/bin/sh", "-ec", "echo ran > " + marker})
				r, err := newUnrestrictedCooperativeRunner(runSpec, stateDir)
				if err != nil {
					t.Fatal(err)
				}
				holdPath := filepath.Join(stateDir, u+".hold")
				recPath := filepath.Join(stateDir, u+".json")

				// Call 1 syncs the newly created .hold file; call 2 is the final
				// syncDir inside writeRecordExclusive for the pending JSON record.
				syncCall := 0
				r.syncDirFn = func(dir string) error {
					syncCall++
					if syncCall == 1 {
						return syncDir(dir)
					}
					if persistentFault || syncCall == 2 {
						return errors.New("injected pending syncDir failure")
					}
					return syncDir(dir)
				}

				d := testDecision(runSpec, Cooperative, u, time.Now().Add(10*time.Second))
				if _, err := r.Run(context.Background(), d); err == nil {
					t.Fatal("Run succeeded despite pending record syncDir failure")
				}
				if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("worker command executed despite pending record syncDir failure: %v", err)
				}

				raw, err := os.ReadFile(recPath)
				if err != nil {
					t.Fatalf("expected durable record after pre-launch failure: %v", err)
				}
				var rec unitRecord
				if err := json.Unmarshal(raw, &rec); err != nil {
					t.Fatalf("corrupt record after pre-launch failure: %v", err)
				}
				if rec.State != coopStateStopped {
					t.Fatalf("expected known pre-launch failure to transition to stopped (not stranded pending), got %q", rec.State)
				}

				if persistentFault {
					// Hold MUST be preserved while syncDir is still failing, and
					// Stop MUST fail closed until syncDir succeeds.
					if _, err := os.Stat(holdPath); err != nil {
						t.Fatalf(".hold was unlinked while syncDir still failed: %v", err)
					}
					if err := r.Stop(context.Background(), u); err == nil {
						t.Fatal("Stop succeeded while syncDir still failed")
					}
					if _, err := os.Stat(holdPath); err != nil {
						t.Fatalf("Stop unlinked .hold while syncDir still failed: %v", err)
					}
					// Once syncDir recovers, Stop MUST durably sync, remove .hold, and return nil.
					r.syncDirFn = syncDir
					if err := r.Stop(context.Background(), u); err != nil {
						t.Fatalf("Stop failed to recover pre-launch pending syncDir failure: %v", err)
					}
				} else {
					// Transient fault: Run's finalizeStoppedRecord already transitioned
					// durably to stopped and removed .hold; Stop MUST sync and return nil.
					if _, err := os.Stat(holdPath); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("expected .hold removed after durable stopped recovery, got %v", err)
					}
					if err := r.Stop(context.Background(), u); err != nil {
						t.Fatalf("Stop failed after transient pre-launch pending syncDir recovery: %v", err)
					}
				}
				if _, err := os.Stat(holdPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("expected .hold removed after recovery Stop, got %v", err)
				}
			})
		}
	})

	t.Run("first_sync_dir_failure_on_hold_recovers_without_weakening_missing_record", func(t *testing.T) {
		for _, persistentFault := range []bool{false, true} {
			name := "transient_first_sync"
			u := "nectere-lease-10101010101010101010101010101010.service"
			if persistentFault {
				name = "persistent_first_sync"
				u = "nectere-lease-20202020202020202020202020202020.service"
			}
			t.Run(name, func(t *testing.T) {
				stateDir := t.TempDir()
				marker := filepath.Join(t.TempDir(), "should_not_run")
				runSpec := testSpec(t, []string{"/bin/sh", "-ec", "echo ran > " + marker})
				r, err := newUnrestrictedCooperativeRunner(runSpec, stateDir)
				if err != nil {
					t.Fatal(err)
				}
				holdPath := filepath.Join(stateDir, u+".hold")
				recPath := filepath.Join(stateDir, u+".json")

				// Fail on the VERY FIRST syncDirFn call (right after .hold creation).
				syncCall := 0
				r.syncDirFn = func(dir string) error {
					syncCall++
					if persistentFault || syncCall == 1 {
						return errors.New("injected first syncDir failure")
					}
					return syncDir(dir)
				}

				d := testDecision(runSpec, Cooperative, u, time.Now().Add(10*time.Second))
				if _, err := r.Run(context.Background(), d); err == nil {
					t.Fatal("Run succeeded despite first syncDir failure")
				}
				if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("worker command executed despite first syncDir failure: %v", err)
				}

				raw, err := os.ReadFile(recPath)
				if err != nil {
					t.Fatalf("expected recoverable stopped record after first syncDir failure: %v", err)
				}
				var rec unitRecord
				if err := json.Unmarshal(raw, &rec); err != nil || rec.State != coopStateStopped {
					t.Fatalf("expected stopped record after first syncDir failure, got %s (%v)", raw, err)
				}

				if persistentFault {
					if _, err := os.Stat(holdPath); err != nil {
						t.Fatalf(".hold was unlinked while syncDir still failed: %v", err)
					}
					if err := r.Stop(context.Background(), u); err == nil {
						t.Fatal("Stop succeeded while syncDir still failed")
					}
					if _, err := os.Stat(holdPath); err != nil {
						t.Fatalf("Stop unlinked .hold while syncDir still failed: %v", err)
					}
					// After storage recovers, fresh runner Stop (restart reconciliation)
					// MUST sync, unlink .hold, and return nil.
					recovered, err := newUnrestrictedCooperativeRunner(runSpec, stateDir)
					if err != nil {
						t.Fatal(err)
					}
					if err := recovered.Stop(context.Background(), u); err != nil {
						t.Fatalf("Stop failed to reconcile after first syncDir recovered: %v", err)
					}
				} else {
					if _, err := os.Stat(holdPath); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("expected .hold removed after durable stopped record on transient first sync: %v", err)
					}
					if err := r.Stop(context.Background(), u); err != nil {
						t.Fatalf("Stop failed after transient first syncDir failure: %v", err)
					}
				}
				if _, err := os.Stat(holdPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("expected .hold removed after reconciliation Stop, got %v", err)
				}

				// Genuinely missing tracking record MUST still fail closed in Stop.
				uMissing := "nectere-lease-30303030303030303030303030303030.service"
				r.syncDirFn = syncDir
				if err := r.Stop(context.Background(), uMissing); err == nil {
					t.Fatal("Stop accepted genuinely missing tracking record")
				}
			})
		}
	})

	t.Run("run_pending_to_running_persistent_rename_failure_retains_proof_and_recovers", func(t *testing.T) {
		stateDir := t.TempDir()
		marker := filepath.Join(t.TempDir(), "should_not_run")
		runSpec := testSpec(t, []string{"/bin/sh", "-ec", "echo ran > " + marker})
		r, err := newUnrestrictedCooperativeRunner(runSpec, stateDir)
		if err != nil {
			t.Fatal(err)
		}
		u := "nectere-lease-40404040404040404040404040404040.service"
		holdPath := filepath.Join(stateDir, u+".hold")
		recPath := filepath.Join(stateDir, u+".json")
		abortPath := filepath.Join(stateDir, u+".aborted")

		// Persistent rename failure defeats both pending->running AND the fallback
		// atomic rename in finalizeStoppedRecord during Run.
		r.renameFn = func(oldpath, newpath string) error {
			return errors.New("injected persistent rename failure")
		}

		d := testDecision(runSpec, Cooperative, u, time.Now().Add(10*time.Second))
		if _, err := r.Run(context.Background(), d); err == nil {
			t.Fatal("Run succeeded despite persistent rename failure during pending->running")
		}
		if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("gated worker command executed despite pending->running rename failure: %v", err)
		}

		// Record remains pending, .hold is preserved, and checksummed .aborted
		// proof retains verifiable evidence that the gate was never released.
		raw, err := os.ReadFile(recPath)
		if err != nil {
			t.Fatal(err)
		}
		var rec unitRecord
		if err := json.Unmarshal(raw, &rec); err != nil || rec.State != coopStatePending {
			t.Fatalf("expected pending record while rename failed, got %s (%v)", raw, err)
		}
		if _, err := os.Stat(holdPath); err != nil {
			t.Fatalf("expected .hold preserved while pending record could not rename: %v", err)
		}
		if _, err := os.Stat(abortPath); err != nil {
			t.Fatalf("expected durable pre-launch abort proof %s: %v", abortPath, err)
		}

		// While rename still fails, Stop MUST fail closed and keep both .hold and .aborted.
		if err := r.Stop(context.Background(), u); err == nil {
			t.Fatal("Stop succeeded while rename still failed")
		}
		if _, err := os.Stat(holdPath); err != nil {
			t.Fatalf("Stop removed .hold while rename still failed: %v", err)
		}
		if _, err := os.Stat(abortPath); err != nil {
			t.Fatalf("Stop removed .aborted while rename still failed: %v", err)
		}

		// Even with valid .aborted proof and rename restored, Stop MUST refuse to
		// remove a live .hold held by another process.
		readyFile := filepath.Join(t.TempDir(), "live.pid")
		holder := exec.Command(os.Args[0], testHoldAndSleep, holdPath, readyFile)
		holder.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := holder.Start(); err != nil {
			t.Fatal(err)
		}
		holderDone := make(chan error, 1)
		go func() {
			holderDone <- holder.Wait()
			close(holderDone)
		}()
		holderReaped := false
		killHolder := func() {
			if holderReaped {
				return
			}
			_ = unix.Kill(-holder.Process.Pid, unix.SIGKILL)
			<-holderDone
			holderReaped = true
		}
		defer killHolder()
		waitForFile(t, readyFile, holderDone, 5*time.Second)

		// Fresh runner (simulating same-boot restart reconciliation with rename recovered).
		recovered, err := newUnrestrictedCooperativeRunner(runSpec, stateDir)
		if err != nil {
			t.Fatal(err)
		}
		if err := recovered.Stop(context.Background(), u); err == nil {
			t.Fatal("Stop finalized pre-launch aborted unit while live process held .hold")
		}
		if _, err := os.Stat(holdPath); err != nil {
			t.Fatalf("Stop removed live .hold during pre-launch abort recovery: %v", err)
		}

		// Tampered .aborted proof MUST NOT authorize recovery of a pending record.
		killHolder()
		origProof, err := os.ReadFile(abortPath)
		if err != nil {
			t.Fatal(err)
		}
		var badProof unitRecord
		if err := json.Unmarshal(origProof, &badProof); err != nil {
			t.Fatal(err)
		}
		badProof.Digest = strings.Repeat("0", 64)
		tampered, err := json.Marshal(badProof)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(abortPath, tampered, 0600); err != nil {
			t.Fatal(err)
		}
		if err := recovered.Stop(context.Background(), u); err == nil {
			t.Fatal("Stop accepted tampered .aborted proof for pending record")
		}
		if err := os.WriteFile(abortPath, origProof, 0600); err != nil {
			t.Fatal(err)
		}

		// With valid .aborted proof, unlocked .hold, and rename restored, same-boot
		// Stop MUST promote pending -> stopped, unlink .hold, clean .aborted, and succeed.
		if err := recovered.Stop(context.Background(), u); err != nil {
			t.Fatalf("same-boot Stop failed to recover pre-launch aborted pending unit: %v", err)
		}
		if _, err := os.Stat(holdPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected .hold removed after recovery Stop, got %v", err)
		}
		if _, err := os.Stat(abortPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected .aborted cleaned after recovery Stop, got %v", err)
		}
		raw, err = os.ReadFile(recPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &rec); err != nil || rec.State != coopStateStopped {
			t.Fatalf("expected promoted stopped state after recovery Stop, got %s (%v)", raw, err)
		}
	})

	t.Run("crash_after_stopped_persisted_cleans_remaining_hold", func(t *testing.T) {
		stateDir := t.TempDir()
		r := testCoopRunner(t, spec, stateDir)
		u := "nectere-lease-cccccccccccccccccccccccccccccccc.service"
		holdPath := filepath.Join(stateDir, u+".hold")
		recPath := filepath.Join(stateDir, u+".json")
		readyFile := filepath.Join(t.TempDir(), "ready.pid")

		worker := exec.Command(os.Args[0], testHoldAndSleep, holdPath, readyFile)
		worker.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := worker.Start(); err != nil {
			t.Fatal(err)
		}
		workerDone := make(chan error, 1)
		go func() {
			workerDone <- worker.Wait()
			close(workerDone)
		}()
		reaped := false
		killWorker := func() {
			if reaped {
				return
			}
			_ = unix.Kill(-worker.Process.Pid, unix.SIGKILL)
			<-workerDone
			reaped = true
		}
		defer killWorker()
		waitForFile(t, readyFile, workerDone, 5*time.Second)

		rec := unitRecord{
			Version: coopStateVersion,
			Unit:    u,
			State:   coopStateStopped,
			BootID:  bootID,
		}
		if err := writeRecordExclusive(recPath, rec); err != nil {
			t.Fatal(err)
		}

		// While live worker still holds .hold, Stop MUST fail closed and keep .hold.
		if err := r.Stop(context.Background(), u); err == nil {
			t.Fatal("Stop returned nil while live process still held .hold")
		}
		if _, err := os.Stat(holdPath); err != nil {
			t.Fatalf("Stop unlinked locked .hold: %v", err)
		}

		// Once worker exits, Stop MUST succeed and clean up the leftover .hold.
		killWorker()
		if err := r.Stop(context.Background(), u); err != nil {
			t.Fatalf("Stop failed to clean unlocked leftover .hold: %v", err)
		}
		if _, err := os.Stat(holdPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected leftover .hold to be removed, got %v", err)
		}
	})
}

func TestValidateUnitRejectsInvalidStopInput(t *testing.T) {
	spec := testSpec(t, []string{"/bin/echo", "ok"})
	r := testCoopRunner(t, spec, t.TempDir())
	for _, bad := range []string{"", "bad.service", fmt.Sprintf("../%s", testUnitA)} {
		if err := r.Stop(context.Background(), bad); err == nil {
			t.Errorf("Stop accepted invalid unit %q", bad)
		}
	}
}
