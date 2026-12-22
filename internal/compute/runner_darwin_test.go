//go:build darwin

package compute

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"golang.org/x/sys/unix"
)

const testSelfDetachSingle = "--nectere-test-self-detach-single"

func init() {
	// Test-only mode for a marker-free, self-detaching single process:
	// closes inherited hold descriptors (fd 3 and fd 5), attempts setsid()
	// (which MUST fail EPERM because NewRunner / NewProviderRunner already
	// placed this process in-place as session leader), records its PID, and
	// execs /bin/sleep with an empty environment so zero env/fd markers remain.
	if len(os.Args) == 3 && os.Args[1] == testSelfDetachSingle {
		readyFile := os.Args[2]
		_ = unix.Close(3)
		_ = unix.Close(5)
		if _, err := unix.Setsid(); err == nil {
			// Process was NOT a session leader and managed to detach!
			syscall.Exit(99)
		}
		if err := os.WriteFile(readyFile, []byte(strconv.Itoa(os.Getpid())), 0600); err != nil {
			syscall.Exit(98)
		}
		_ = unix.Exec("/bin/sleep", []string{"/bin/sleep", "30"}, []string{})
		syscall.Exit(97)
	}
}

func TestCooperativeNewRunnerDisallowsForkWithoutMarkers(t *testing.T) {
	spec := testSpec(t, []string{"/bin/sh", "-ec", "exec 3>&- 5>&-; unset HOME TMPDIR; /bin/sh -c 'echo escaped > leaf' & wait"})
	r, err := NewRunner(spec, Cooperative, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(10*time.Second))
	if _, err := r.Run(context.Background(), d); err == nil {
		t.Fatal("NewRunner(Cooperative) permitted background fork")
	}
	if err := r.Stop(context.Background(), d.Unit); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(spec.Workspace, "leaf")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("forked child escaped NewRunner(Cooperative) and wrote leaf")
	}
}

func TestCooperativeProviderCancelMarkerFreeSingleProcess(t *testing.T) {
	ctors := []struct {
		name string
		fn   func(leaseworker.Spec, string, string) (Runner, error)
	}{
		{"NewRunner", NewRunner},
		{"NewProviderRunner", NewProviderRunner},
	}
	for _, ctor := range ctors {
		t.Run(ctor.name, func(t *testing.T) {
			stateDir := t.TempDir()
			spec := testSpec(t, []string{os.Args[0], testSelfDetachSingle, "ready.pid"})
			r, err := ctor.fn(spec, Cooperative, stateDir)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			d := testDecision(spec, Cooperative, testUnitA, time.Now().Add(15*time.Second))

			done := make(chan error, 1)
			go func() {
				_, err := r.Run(ctx, d)
				done <- err
				close(done)
			}()

			readyPath := filepath.Join(spec.Workspace, "ready.pid")
			waitForFile(t, readyPath, done, 5*time.Second)

			pidBytes, err := os.ReadFile(readyPath)
			if err != nil {
				t.Fatal(err)
			}
			workerPID, err := strconv.Atoi(strings.TrimSpace(string(pidBytes)))
			if err != nil || workerPID <= 1 {
				t.Fatalf("invalid worker pid %q", string(pidBytes))
			}
			if err := unix.Kill(workerPID, 0); err != nil {
				t.Fatalf("marker-free worker pid %d not alive before cancel: %v", workerPID, err)
			}

			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got %v", err)
			}
			if err := unix.Kill(workerPID, 0); !errors.Is(err, unix.ESRCH) {
				t.Fatalf("marker-free worker pid %d survived cancellation: %v", workerPID, err)
			}
			if err := r.Stop(context.Background(), testUnitA); err != nil {
				t.Fatalf("Stop after cancellation failed: %v", err)
			}
		})
	}
}

func TestCooperativeProviderRestartMarkerFreeSingleProcess(t *testing.T) {
	const helperEnv = "NECTERE_TEST_PROVIDER_CRASH_HELPER"
	if payload := os.Getenv(helperEnv); payload != "" {
		var cfg struct {
			Ctor     string           `json:"ctor"`
			Spec     leaseworker.Spec `json:"spec"`
			StateDir string           `json:"state_dir"`
			Unit     string           `json:"unit"`
		}
		if err := json.Unmarshal([]byte(payload), &cfg); err != nil {
			t.Fatal(err)
		}
		ctor := NewRunner
		if cfg.Ctor == "NewProviderRunner" {
			ctor = NewProviderRunner
		}
		r, err := ctor(cfg.Spec, Cooperative, cfg.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		d := testDecision(cfg.Spec, Cooperative, cfg.Unit, time.Now().Add(30*time.Second))
		_, err = r.Run(context.Background(), d)
		t.Fatalf("helper (%s) returned before simulated crash: %v", cfg.Ctor, err)
	}

	for _, ctorName := range []string{"NewRunner", "NewProviderRunner"} {
		t.Run(ctorName, func(t *testing.T) {
			stateDir := t.TempDir()
			spec := testSpec(t, []string{os.Args[0], testSelfDetachSingle, "ready.pid"})
			spec.TimeoutSeconds = 30
			payload, err := json.Marshal(struct {
				Ctor     string           `json:"ctor"`
				Spec     leaseworker.Spec `json:"spec"`
				StateDir string           `json:"state_dir"`
				Unit     string           `json:"unit"`
			}{
				Ctor:     ctorName,
				Spec:     spec,
				StateDir: stateDir,
				Unit:     testUnitB,
			})
			if err != nil {
				t.Fatal(err)
			}

			helper := exec.Command(os.Args[0], "-test.run=^TestCooperativeProviderRestartMarkerFreeSingleProcess$")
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
			defer func() { _ = helper.Process.Kill() }()

			readyPath := filepath.Join(spec.Workspace, "ready.pid")
			waitForFile(t, readyPath, helperDone, 8*time.Second)

			pidBytes, err := os.ReadFile(readyPath)
			if err != nil {
				t.Fatal(err)
			}
			workerPID, err := strconv.Atoi(strings.TrimSpace(string(pidBytes)))
			if err != nil || workerPID <= 1 {
				t.Fatalf("invalid worker pid %q", string(pidBytes))
			}
			defer func() { _ = unix.Kill(workerPID, unix.SIGKILL) }()

			// Verify durable record matches the actual marker-free worker PID == PGID.
			recPath := filepath.Join(stateDir, testUnitB+".json")
			raw, err := os.ReadFile(recPath)
			if err != nil {
				t.Fatalf("missing durable state file: %v", err)
			}
			var rec unitRecord
			if err := json.Unmarshal(raw, &rec); err != nil || rec.State != coopStateRunning || rec.PID != workerPID || rec.PGID != workerPID {
				t.Fatalf("durable record mismatch: workerPID=%d record=%s (%v)", workerPID, raw, err)
			}

			// Crash the provider subprocess with SIGKILL while the marker-free worker runs.
			if err := helper.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			<-helperDone

			// Confirm the marker-free /bin/sleep worker survived the provider crash.
			if err := unix.Kill(workerPID, 0); err != nil {
				t.Fatalf("expected marker-free worker pid %d to survive provider crash, got %v", workerPID, err)
			}

			// Construct a fresh runner via the same constructor after restart and invoke Stop.
			ctor := NewRunner
			if ctorName == "NewProviderRunner" {
				ctor = NewProviderRunner
			}
			restarted, err := ctor(spec, Cooperative, stateDir)
			if err != nil {
				t.Fatal(err)
			}
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := restarted.Stop(stopCtx, testUnitB); err != nil {
				t.Fatalf("post-restart Stop (%s) failed on marker-free session leader: %v", ctorName, err)
			}

			// Confirm the marker-free worker is conclusively dead and record is stopped.
			if err := unix.Kill(workerPID, 0); !errors.Is(err, unix.ESRCH) {
				t.Fatalf("marker-free worker pid %d survived post-restart Stop: %v", workerPID, err)
			}
			raw, err = os.ReadFile(recPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(raw, &rec); err != nil || rec.State != coopStateStopped {
				t.Fatalf("expected stopped state after Stop, got %s", raw)
			}
		})
	}
}
