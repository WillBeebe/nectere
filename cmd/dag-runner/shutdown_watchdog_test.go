package main

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestShutdownWatchdog_FastCleanDrainNeverTrips(t *testing.T) {
	var dumpBuf bytes.Buffer
	var logMu sync.Mutex
	var logs []string
	var forceExitCalled atomic.Bool

	drainRan := atomic.Bool{}
	timedOut := runWithShutdownWatchdog("binary_reload", shutdownWatchdogConfig{
		HardDeadline: 500 * time.Millisecond,
		DumpWriter:   &dumpBuf,
		Logf: func(format string, args ...any) {
			logMu.Lock()
			defer logMu.Unlock()
			logs = append(logs, fmt.Sprintf(format, args...))
		},
		ForceExit: func(code int) {
			forceExitCalled.Store(true)
		},
	}, func() {
		time.Sleep(10 * time.Millisecond)
		drainRan.Store(true)
	})

	if timedOut {
		t.Fatalf("expected fast clean drain not to trip watchdog")
	}
	if !drainRan.Load() {
		t.Fatalf("expected drainFn to complete")
	}
	if forceExitCalled.Load() {
		t.Fatalf("expected ForceExit not to be called on clean drain")
	}
	if dumpBuf.Len() != 0 {
		t.Fatalf("expected no stack dump on clean drain, got %d bytes", dumpBuf.Len())
	}
	logMu.Lock()
	defer logMu.Unlock()
	if len(logs) != 0 {
		t.Fatalf("expected no watchdog logs on clean drain, got %v", logs)
	}
}

func TestShutdownWatchdog_HungDrainDumpsStacksAndForcesExit(t *testing.T) {
	var dumpBuf bytes.Buffer
	var logMu sync.Mutex
	var logs []string
	var exitCode atomic.Int32
	var forceExitCalled atomic.Bool

	releaseHungDrain := make(chan struct{})
	drainExited := make(chan struct{})
	defer func() {
		close(releaseHungDrain)
		<-drainExited
	}()

	start := time.Now()
	timedOut := runWithShutdownWatchdog("binary_reload", shutdownWatchdogConfig{
		HardDeadline: 80 * time.Millisecond,
		DumpWriter:   &dumpBuf,
		Logf: func(format string, args ...any) {
			logMu.Lock()
			defer logMu.Unlock()
			logs = append(logs, fmt.Sprintf(format, args...))
		},
		ForceExit: func(code int) {
			exitCode.Store(int32(code))
			forceExitCalled.Store(true)
		},
		ExitCode: 2,
	}, func() {
		defer close(drainExited)
		<-releaseHungDrain
	})
	elapsed := time.Since(start)

	if !timedOut {
		t.Fatalf("expected hung drain to trip watchdog")
	}
	if !forceExitCalled.Load() {
		t.Fatalf("expected ForceExit to be invoked on hung drain")
	}
	if got := exitCode.Load(); got != 2 {
		t.Fatalf("expected exit code 2, got %d", got)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected bounded force-exit near 80ms, took %s", elapsed)
	}

	dump := dumpBuf.String()
	if !strings.Contains(dump, "dag-runner shutdown watchdog timeout") {
		t.Fatalf("expected stack dump header, got: %q", dump)
	}
	if !strings.Contains(dump, "reason=binary_reload") {
		t.Fatalf("expected reason in stack dump header, got: %q", dump)
	}
	if !strings.Contains(dump, "goroutine ") {
		t.Fatalf("expected live goroutine stack trace in dump, got: %q", dump)
	}

	logMu.Lock()
	defer logMu.Unlock()
	if len(logs) != 1 || !strings.Contains(logs[0], "shutdown_watchdog_timeout") {
		t.Fatalf("expected watchdog timeout log line, got %v", logs)
	}
}

func TestResolveShutdownHardDeadline(t *testing.T) {
	t.Setenv(shutdownWatchdogEnvVar, "")
	if got := resolveShutdownHardDeadline(3 * time.Second); got != minShutdownWatchdogDeadline {
		t.Fatalf("3s drain timeout should clamp to min %s, got %s", minShutdownWatchdogDeadline, got)
	}
	if got := resolveShutdownHardDeadline(12 * time.Second); got != 17*time.Second {
		t.Fatalf("12s drain timeout should yield 17s, got %s", got)
	}

	t.Setenv(shutdownWatchdogEnvVar, "250ms")
	if got := resolveShutdownHardDeadline(3 * time.Second); got != 250*time.Millisecond {
		t.Fatalf("env override should yield 250ms, got %s", got)
	}

	t.Setenv(shutdownWatchdogEnvVar, "invalid")
	if got := resolveShutdownHardDeadline(3 * time.Second); got != minShutdownWatchdogDeadline {
		t.Fatalf("invalid env override should fall back to %s, got %s", minShutdownWatchdogDeadline, got)
	}
}

type blockingWriter struct {
	blockCh chan struct{}
	doneCh  chan struct{}
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	defer close(w.doneCh)
	<-w.blockCh
	return len(p), nil
}

func TestShutdownWatchdog_BlockedLogfDoesNotBlockForceExit(t *testing.T) {
	var dumpBuf bytes.Buffer
	var forceExitCalled atomic.Bool
	var exitCode atomic.Int32

	releaseDrain := make(chan struct{})
	drainExited := make(chan struct{})
	releaseLog := make(chan struct{})
	logExited := make(chan struct{})
	defer func() {
		close(releaseLog)
		<-logExited
		close(releaseDrain)
		<-drainExited
	}()

	start := time.Now()
	timedOut := runWithShutdownWatchdog("binary_reload", shutdownWatchdogConfig{
		HardDeadline:    50 * time.Millisecond,
		DiagnosticGrace: 60 * time.Millisecond,
		DumpWriter:      &dumpBuf,
		Logf: func(format string, args ...any) {
			defer close(logExited)
			<-releaseLog
		},
		ForceExit: func(code int) {
			exitCode.Store(int32(code))
			forceExitCalled.Store(true)
		},
		ExitCode: 3,
	}, func() {
		defer close(drainExited)
		<-releaseDrain
	})
	elapsed := time.Since(start)

	if !timedOut {
		t.Fatalf("expected watchdog timeout")
	}
	if !forceExitCalled.Load() {
		t.Fatalf("expected ForceExit to run even while Logf is blocked")
	}
	if got := exitCode.Load(); got != 3 {
		t.Fatalf("expected exit code 3, got %d", got)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected bounded force-exit while Logf blocked, took %s", elapsed)
	}
	// Assert Logf is still blocked (we have not released releaseLog yet).
	select {
	case <-logExited:
		t.Fatalf("expected Logf to still be blocked before release")
	default:
	}
	// DumpWriter ran independently and completed.
	if !strings.Contains(dumpBuf.String(), "goroutine ") {
		t.Fatalf("expected independent stack dump even when Logf is blocked, got %q", dumpBuf.String())
	}
}

func TestShutdownWatchdog_BlockedDumpWriterDoesNotBlockForceExit(t *testing.T) {
	var logMu sync.Mutex
	var logs []string
	var forceExitCalled atomic.Bool
	var exitCode atomic.Int32

	releaseDrain := make(chan struct{})
	drainExited := make(chan struct{})
	bw := &blockingWriter{
		blockCh: make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	defer func() {
		close(bw.blockCh)
		<-bw.doneCh
		close(releaseDrain)
		<-drainExited
	}()

	start := time.Now()
	timedOut := runWithShutdownWatchdog("binary_reload", shutdownWatchdogConfig{
		HardDeadline:    50 * time.Millisecond,
		DiagnosticGrace: 60 * time.Millisecond,
		DumpWriter:      bw,
		Logf: func(format string, args ...any) {
			logMu.Lock()
			defer logMu.Unlock()
			logs = append(logs, fmt.Sprintf(format, args...))
		},
		ForceExit: func(code int) {
			exitCode.Store(int32(code))
			forceExitCalled.Store(true)
		},
		ExitCode: 4,
	}, func() {
		defer close(drainExited)
		<-releaseDrain
	})
	elapsed := time.Since(start)

	if !timedOut {
		t.Fatalf("expected watchdog timeout")
	}
	if !forceExitCalled.Load() {
		t.Fatalf("expected ForceExit to run even while DumpWriter is blocked")
	}
	if got := exitCode.Load(); got != 4 {
		t.Fatalf("expected exit code 4, got %d", got)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected bounded force-exit while DumpWriter blocked, took %s", elapsed)
	}
	// Assert DumpWriter is still blocked (we have not released bw.blockCh yet).
	select {
	case <-bw.doneCh:
		t.Fatalf("expected DumpWriter to still be blocked before release")
	default:
	}
	// Logf ran independently and completed.
	logMu.Lock()
	defer logMu.Unlock()
	if len(logs) != 1 || !strings.Contains(logs[0], "shutdown_watchdog_timeout") {
		t.Fatalf("expected independent Logf output even when DumpWriter is blocked, got %v", logs)
	}
}
