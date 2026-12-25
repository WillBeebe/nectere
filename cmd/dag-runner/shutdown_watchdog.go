package main

import (
	"fmt"
	"io"
	"log"
	"os"
	"runtime"
	"strings"
	"time"
)

const (
	defaultShutdownWatchdogGrace   = 5 * time.Second
	minShutdownWatchdogDeadline    = 10 * time.Second
	defaultShutdownDiagnosticGrace = 1 * time.Second
	defaultShutdownStackBufSize    = 256 * 1024
	maxShutdownStackBufSize        = 4 * 1024 * 1024
	defaultShutdownWatchdogExit    = 1
	shutdownWatchdogEnvVar         = "NECTERE_SHUTDOWN_WATCHDOG_TIMEOUT"
)

type shutdownWatchdogConfig struct {
	HardDeadline    time.Duration
	DiagnosticGrace time.Duration
	DumpWriter      io.Writer
	Logf            func(format string, args ...any)
	ForceExit       func(code int)
	ExitCode        int
	StackBufSize    int
}

// resolveShutdownHardDeadline computes the hard wall-clock deadline for
// initiateShutdown. If NECTERE_SHUTDOWN_WATCHDOG_TIMEOUT is set to a valid
// positive duration, it overrides the computed default.
func resolveShutdownHardDeadline(drainTimeout time.Duration) time.Duration {
	if raw := strings.TrimSpace(os.Getenv(shutdownWatchdogEnvVar)); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 {
			return parsed
		}
	}
	return computeShutdownHardDeadline(drainTimeout)
}

func computeShutdownHardDeadline(drainTimeout time.Duration) time.Duration {
	if drainTimeout <= 0 {
		return minShutdownWatchdogDeadline
	}
	deadline := drainTimeout + defaultShutdownWatchdogGrace
	if deadline < minShutdownWatchdogDeadline {
		return minShutdownWatchdogDeadline
	}
	return deadline
}

// captureAllGoroutineStacks captures stack traces for all live goroutines,
// growing the buffer up to maxShutdownStackBufSize to avoid truncation.
func captureAllGoroutineStacks(initialSize int) []byte {
	size := initialSize
	if size <= 0 {
		size = defaultShutdownStackBufSize
	}
	if size > maxShutdownStackBufSize {
		size = maxShutdownStackBufSize
	}
	for {
		buf := make([]byte, size)
		n := runtime.Stack(buf, true)
		if n < len(buf) || size >= maxShutdownStackBufSize {
			return buf[:n]
		}
		size *= 2
		if size > maxShutdownStackBufSize {
			size = maxShutdownStackBufSize
		}
	}
}

// runWithShutdownWatchdog executes drainFn under a hard wall-clock deadline.
// If drainFn finishes before HardDeadline, the watchdog is disarmed and false
// is returned. If HardDeadline expires while drainFn is still wedged, all
// goroutine stacks are dumped to DumpWriter and ForceExit is invoked.
func runWithShutdownWatchdog(reason string, cfg shutdownWatchdogConfig, drainFn func()) (timedOut bool) {
	deadline := cfg.HardDeadline
	if deadline <= 0 {
		deadline = minShutdownWatchdogDeadline
	}
	diagGrace := cfg.DiagnosticGrace
	if diagGrace <= 0 {
		diagGrace = defaultShutdownDiagnosticGrace
	}
	logf := cfg.Logf
	if logf == nil {
		logf = log.Printf
	}
	dumpWriter := cfg.DumpWriter
	if dumpWriter == nil {
		dumpWriter = os.Stderr
	}
	forceExit := cfg.ForceExit
	if forceExit == nil {
		forceExit = os.Exit
	}
	exitCode := cfg.ExitCode
	if exitCode == 0 {
		exitCode = defaultShutdownWatchdogExit
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		if drainFn != nil {
			drainFn()
		}
	}()

	timer := time.NewTimer(deadline)
	defer timer.Stop()

	select {
	case <-done:
		return false
	case <-timer.C:
		goroutines := runtime.NumGoroutine()
		stacks := captureAllGoroutineStacks(cfg.StackBufSize)

		// Run log and stack-dump diagnostics independently under a bounded grace
		// period so a full or undrained stderr/log pipe cannot wedge ForceExit.
		logDone := make(chan struct{})
		go func() {
			defer close(logDone)
			logf("[dag-runner] shutdown_watchdog_timeout reason=%s deadline=%s goroutines=%d; dumping goroutine stacks and forcing exit",
				reason, deadline, goroutines)
		}()

		dumpDone := make(chan struct{})
		go func() {
			defer close(dumpDone)
			_, _ = fmt.Fprintf(dumpWriter,
				"\n=== dag-runner shutdown watchdog timeout (reason=%s deadline=%s goroutines=%d) ===\n%s\n=== end goroutine stack dump ===\n",
				reason, deadline, goroutines, stacks)
		}()

		diagTimer := time.NewTimer(diagGrace)
		defer diagTimer.Stop()
		waitLog, waitDump := logDone, dumpDone
		for waitLog != nil || waitDump != nil {
			select {
			case <-waitLog:
				waitLog = nil
			case <-waitDump:
				waitDump = nil
			case <-diagTimer.C:
				waitLog = nil
				waitDump = nil
			}
		}

		forceExit(exitCode)
		return true
	}
}
