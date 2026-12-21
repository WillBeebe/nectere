//go:build linux || darwin

package compute

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"golang.org/x/sys/unix"
)

const (
	coopExecArg      = "--nectere-internal-coop-exec"
	coopStateVersion = 1
	coopStatePending = "pending"
	coopStateRunning = "running"
	coopStateStopped = "stopped"
	coopTempPrefix   = "nectere-coop-"
)

func init() {
	if len(os.Args) == 2 && os.Args[1] == coopExecArg {
		runCoopExecHelper()
	}
}

type coopExecRequest struct {
	SingleProcess bool     `json:"single_process,omitempty"`
	Command       []string `json:"command"`
	Env           []string `json:"env"`
	Dir           string   `json:"dir"`
}

// runCoopExecHelper acts as the authenticated process-group leader (PID == PGID)
// for a cooperative unit. It blocks on an inherited gate pipe (fd 3) until the
// parent durably persists and fsyncs its PID, PGID, start time, and boot ID.
// Once released, it acquires a shared flock on the per-unit hold file (fd 5),
// passes that hold descriptor without O_CLOEXEC to the operator command (so even
// detached setsid/setpgid descendants inherit the shared lock), and waits for
// the command to exit so the recorded PGID leader remains alive while work runs.
func runCoopExecHelper() {
	unix.CloseOnExec(3)
	unix.CloseOnExec(4)
	unix.CloseOnExec(5)
	gate := os.NewFile(3, "coop-gate")
	errPipe := os.NewFile(4, "coop-err")
	holdFile := os.NewFile(5, "coop-hold")

	fail := func(code int, msg string) {
		if msg != "" {
			_, _ = io.WriteString(errPipe, msg)
		}
		_ = errPipe.Close()
		syscall.Exit(code)
	}

	reader := bufio.NewReaderSize(gate, 1<<20)
	line, err := reader.ReadBytes('\n')
	if err != nil {
		syscall.Exit(1)
	}
	goByte, err := reader.ReadByte()
	if err != nil || goByte != 'G' {
		syscall.Exit(1)
	}
	var req coopExecRequest
	if err := json.Unmarshal(line, &req); err != nil {
		fail(126, "invalid launch payload: "+err.Error())
	}
	if len(req.Command) == 0 || !filepath.IsAbs(req.Command[0]) || req.Dir == "" {
		fail(126, "invalid launch command or working directory")
	}
	if err := unix.Flock(int(holdFile.Fd()), unix.LOCK_SH); err != nil {
		fail(126, "flock hold: "+err.Error())
	}

	if req.SingleProcess {
		// The remote provider does not launch a second, untracked process.
		// Replace the already recorded session leader. Its PID and PGID
		// survive exec and it cannot detach with another setsid or setpgid.
		// The first executable installs the no-fork policy before the recipe.
		if _, err := unix.FcntlInt(holdFile.Fd(), unix.F_SETFD, 0); err != nil {
			fail(126, "hold descriptor: "+err.Error())
		}
		if err := unix.Exec(req.Command[0], req.Command, req.Env); err != nil {
			fail(127, "exec: "+err.Error())
		}
	}
	child := exec.Command(req.Command[0], req.Command[1:]...)
	child.Dir = req.Dir
	child.Env = req.Env
	child.Stdout = os.Stdout
	child.Stderr = os.Stderr
	// ExtraFiles passes holdFile to child at fd 3 without O_CLOEXEC, so child
	// and all descendants (including setsid/setpgid detached children) keep the
	// shared flock held in the kernel until every descendant exits.
	child.ExtraFiles = []*os.File{holdFile}

	if err := child.Start(); err != nil {
		fail(127, "exec: "+err.Error())
	}
	// Closing errPipe with zero bytes tells the parent that child.Start succeeded.
	_ = errPipe.Close()
	_ = gate.Close()

	waitErr := child.Wait()
	_ = holdFile.Close()
	if waitErr == nil {
		syscall.Exit(0)
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		if code := exitErr.ExitCode(); code >= 0 {
			syscall.Exit(code)
		}
	}
	syscall.Exit(1)
}

type procTime struct {
	Sec  int64
	Usec int64
}

func (t procTime) before(other procTime) bool {
	return t.Sec < other.Sec || (t.Sec == other.Sec && t.Usec < other.Usec)
}

type procInfo struct {
	PID       int
	PGID      int
	UID       uint32
	StartTime procTime
}

type unitRecord struct {
	Version         int    `json:"version"`
	Unit            string `json:"unit"`
	Fence           int64  `json:"fence,omitempty"`
	State           string `json:"state"`
	BootID          string `json:"boot_id"`
	ParentPID       int    `json:"parent_pid,omitempty"`
	ParentStartSec  int64  `json:"parent_start_sec,omitempty"`
	ParentStartUsec int64  `json:"parent_start_usec,omitempty"`
	PID             int    `json:"pid,omitempty"`
	PGID            int    `json:"pgid,omitempty"`
	StartRecorded   bool   `json:"start_recorded,omitempty"`
	StartSec        int64  `json:"start_sec,omitempty"`
	StartUsec       int64  `json:"start_usec,omitempty"`
	Command0        string `json:"command0,omitempty"`
	TempDir         string `json:"temp_dir,omitempty"`
	Digest          string `json:"digest"`
}

func (u unitRecord) startTime() procTime {
	return procTime{Sec: u.StartSec, Usec: u.StartUsec}
}

func (u unitRecord) computeDigest() string {
	u.Digest = ""
	b, _ := json.Marshal(u)
	h := sha256.New()
	h.Write([]byte("nectere/coop-unit-record/v1\x00"))
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}

func sameBootID(a, b string) bool {
	return strings.EqualFold(a, b)
}

func (r *coopRunner) holdExistsAndUnlocked(unit string) bool {
	holdFree, err := r.checkHoldLockFree(unit)
	return err == nil && holdFree
}

func (r *coopRunner) ensureHoldUnlocked(unit string) error {
	holdFree, err := r.checkHoldLockFree(unit)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if !holdFree {
		return fmt.Errorf("unit hold lock for %s is still held by a live process", unit)
	}
	return nil
}

func (r *coopRunner) removeHoldIfUnlocked(unit string) error {
	if err := r.ensureHoldUnlocked(unit); err != nil {
		return err
	}
	if err := os.Remove(r.holdPath(unit)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return r.syncDirFn(r.stateDir)
}

func (r *coopRunner) removeAbortProofIfPresent(unit string) error {
	if err := os.Remove(r.abortPath(unit)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return r.syncDirFn(r.stateDir)
}

// finalizeStoppedRecord durably persists State="stopped" (including directory
// sync) BEFORE unlinking <unit>.hold so a crash or persistence/sync failure can
// never leave State="running" (or an unsynced stopped record) without its .hold
// file. Any removal of .hold is also directory-synced before returning nil.
func (r *coopRunner) finalizeStoppedRecord(recPath string, rec unitRecord) error {
	if err := r.markRecordStopped(recPath, rec); err != nil {
		return err
	}
	return r.removeHoldIfUnlocked(rec.Unit)
}

// recordPreLaunchStopped durably records a known pre-launch abort (before any
// tracking record existed and before any child process was spawned) as
// State="stopped" via O_CREATE|O_EXCL so it never overwrites a prior record.
// It preserves .hold until the stopped record is directory-synced, and removes
// only the newly created unused .hold if a prior record already existed.
func (r *coopRunner) recordPreLaunchStopped(recPath string, rec unitRecord) {
	rec.State = coopStateStopped
	created, err := r.writeRecordExclusive(recPath, rec)
	if err != nil {
		if !created && errors.Is(err, os.ErrExist) {
			_ = os.Remove(r.holdPath(rec.Unit))
			_ = r.syncDirFn(r.stateDir)
		}
		return
	}
	_ = r.removeHoldIfUnlocked(rec.Unit)
}

// finalizePreLaunchAborted records a known pre-gate-release abort where no
// operator work was ever started and any gated helper has been reaped with its
// hold lock unlocked. If renaming State="stopped" into recPath fails (e.g. a
// persistent rename failure), it writes a checksummed <unit>.aborted proof via
// O_CREATE|O_EXCL (requiring no rename) while preserving <unit>.hold so a later
// Stop can durably promote the pending record to stopped once rename recovers.
func (r *coopRunner) finalizePreLaunchAborted(recPath string, rec unitRecord) error {
	err := r.finalizeStoppedRecord(recPath, rec)
	if err == nil {
		return nil
	}
	if r.recordOnDiskIsStopped(recPath, rec.Unit) {
		return err
	}
	proof := rec
	proof.State = coopStateStopped
	_, _ = r.writeRecordExclusive(r.abortPath(rec.Unit), proof)
	return err
}

func (r *coopRunner) recordOnDiskIsStopped(recPath, unit string) bool {
	data, err := os.ReadFile(recPath)
	if err != nil {
		return false
	}
	var rec unitRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return false
	}
	return rec.Version == coopStateVersion &&
		rec.Unit == unit &&
		rec.State == coopStateStopped &&
		validateBootID(rec.BootID) == nil &&
		rec.Digest != "" &&
		rec.Digest == rec.computeDigest()
}

func (r *coopRunner) hasValidPreLaunchAbortProof(unit, expectedBootID string, expectedFence int64) bool {
	data, err := os.ReadFile(r.abortPath(unit))
	if err != nil {
		return false
	}
	var proof unitRecord
	if err := json.Unmarshal(data, &proof); err != nil {
		return false
	}
	return proof.Version == coopStateVersion &&
		proof.Unit == unit &&
		proof.Fence == expectedFence &&
		proof.State == coopStateStopped &&
		validateBootID(proof.BootID) == nil &&
		sameBootID(proof.BootID, expectedBootID) &&
		proof.Digest != "" &&
		proof.Digest == proof.computeDigest()
}

func (r *coopRunner) writeRecordExclusive(path string, rec unitRecord) (bool, error) {
	return writeRecordExclusiveWithSync(path, rec, r.syncDirFn)
}

func (r *coopRunner) writeRecordAtomic(path string, rec unitRecord) error {
	return writeRecordAtomicWithHooks(path, rec, r.renameFn, r.syncDirFn)
}

func (r *coopRunner) markRecordStopped(path string, rec unitRecord) error {
	rec.State = coopStateStopped
	return r.writeRecordAtomic(path, rec)
}

// validateBootID enforces canonical 36-byte UUID syntax (as emitted by macOS
// kern.bootsessionuuid and Linux /proc/sys/kernel/random/boot_id) and rejects
// empty, malformed, or all-zero values so damaged records never trigger a
// reboot shortcut.
func validateBootID(id string) error {
	if len(id) != 36 {
		return fmt.Errorf("invalid boot_id %q", id)
	}
	allZero := true
	for i := 0; i < len(id); i++ {
		c := id[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return fmt.Errorf("invalid boot_id %q", id)
			}
			continue
		}
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return fmt.Errorf("invalid boot_id %q", id)
		}
		if c != '0' {
			allZero = false
		}
	}
	if allZero {
		return fmt.Errorf("invalid all-zero boot_id %q", id)
	}
	return nil
}

type activeCoopUnit struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type coopRunner struct {
	commandPrefix []string
	spec          leaseworker.Spec
	stateDir      string
	now           func() time.Time
	bootID        func() (string, error)
	procTime      func(int) (procTime, error)
	listPgrp      func(int) ([]procInfo, error)
	findTagged    func(string, procTime) ([]procInfo, error)
	killFn        func(int, syscall.Signal) error
	renameFn      func(string, string) error
	syncDirFn     func(string) error

	mu     sync.Mutex
	active map[string]*activeCoopUnit
}

func newUnrestrictedCooperativeRunner(spec leaseworker.Spec, stateDir string) (*coopRunner, error) {
	realState, err := validateStateDir(stateDir, spec.Workspace, true)
	if err != nil {
		return nil, err
	}
	bootID, err := hostBootID()
	if err != nil {
		return nil, fmt.Errorf("resolve host boot identity: %w", err)
	}
	if err := validateBootID(bootID); err != nil {
		return nil, fmt.Errorf("resolve host boot identity: %w", err)
	}
	return &coopRunner{
		spec:       spec,
		stateDir:   realState,
		now:        time.Now,
		bootID:     hostBootID,
		procTime:   hostProcessStartTime,
		listPgrp:   hostListProcessGroup,
		findTagged: hostFindTaggedProcesses,
		killFn:     unix.Kill,
		renameFn:   os.Rename,
		syncDirFn:  syncDir,
		active:     make(map[string]*activeCoopUnit),
	}, nil
}

func (r *coopRunner) recordPath(unit string) string {
	return filepath.Join(r.stateDir, unit+".json")
}

func (r *coopRunner) holdPath(unit string) string {
	return filepath.Join(r.stateDir, unit+".hold")
}

func (r *coopRunner) abortPath(unit string) string {
	return filepath.Join(r.stateDir, unit+".aborted")
}

func (r *coopRunner) Run(ctx context.Context, d Decision) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	deadline, err := validateDecisionContext(ctx, d, r.spec, Cooperative, r.now())
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := runCtx.Err(); err != nil {
		return nil, err
	}

	bootID, err := r.bootID()
	if err != nil {
		return nil, fmt.Errorf("read host boot identity: %w", err)
	}
	if err := validateBootID(bootID); err != nil {
		return nil, fmt.Errorf("read host boot identity: %w", err)
	}
	parentPID := os.Getpid()
	parentStart, err := r.procTime(parentPID)
	if err != nil {
		return nil, fmt.Errorf("read coordinator start time: %w", err)
	}
	executable, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("locate launcher executable: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", coopTempPrefix)
	if err != nil {
		return nil, fmt.Errorf("create cooperative temp dir: %w", err)
	}
	keepTemp := false
	defer func() {
		if !keepTemp {
			safeRemoveTempDir(tmpDir)
		}
	}()

	au := &activeCoopUnit{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	r.mu.Lock()
	if _, exists := r.active[d.Unit]; exists {
		r.mu.Unlock()
		return nil, fmt.Errorf("unit %s is already active", d.Unit)
	}
	r.active[d.Unit] = au
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.active, d.Unit)
		r.mu.Unlock()
		close(au.done)
	}()

	rec := unitRecord{
		Version:         coopStateVersion,
		Unit:            d.Unit,
		Fence:           d.Fence,
		State:           coopStatePending,
		BootID:          bootID,
		ParentPID:       parentPID,
		ParentStartSec:  parentStart.Sec,
		ParentStartUsec: parentStart.Usec,
		Command0:        r.spec.Command[0],
		TempDir:         tmpDir,
	}
	recPath := r.recordPath(d.Unit)
	holdPath := r.holdPath(d.Unit)

	// Claim the exclusive hold file FIRST before creating any tracking record.
	// If .hold already exists (e.g. a surviving worker after a lost .json record),
	// fail closed without creating or overwriting .json or unlinking .hold.
	holdFile, err := os.OpenFile(holdPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil, fmt.Errorf("unit %s hold lock already exists (ambiguous prior run)", d.Unit)
		}
		return nil, fmt.Errorf("create unit hold lock file: %w", err)
	}
	if err := r.syncDirFn(r.stateDir); err != nil {
		_ = holdFile.Close()
		// We created .hold exclusively and have not spawned any child process.
		// Record a recoverable pre-launch stopped record (preserving .hold if
		// syncDir continues to fail) so Stop can reconcile once storage recovers,
		// without weakening missing-record rejection or overwriting prior records.
		r.recordPreLaunchStopped(recPath, rec)
		return nil, fmt.Errorf("sync hold lock file: %w", err)
	}

	// Durably claim this unit record on disk BEFORE spawning any child process.
	// O_CREATE|O_EXCL prevents duplicate runs of the same unit.
	created, err := r.writeRecordExclusive(recPath, rec)
	if err != nil {
		_ = holdFile.Close()
		if !created {
			_ = os.Remove(holdPath)
			_ = r.syncDirFn(r.stateDir)
			if errors.Is(err, os.ErrExist) {
				return nil, fmt.Errorf("unit %s already launched or stopped", d.Unit)
			}
			return nil, fmt.Errorf("persist pending unit record: %w", err)
		}
		// We created recPath exclusively and never started any child process.
		// Preserve .hold and transition the known pre-launch failure durably to
		// stopped rather than stranding a pending record or unlinking .hold early.
		_ = r.finalizePreLaunchAborted(recPath, rec)
		return nil, fmt.Errorf("persist pending unit record: %w", err)
	}

	env := sanitizedCoopEnv(tmpDir)
	gateR, gateW, err := os.Pipe()
	if err != nil {
		_ = holdFile.Close()
		_ = r.finalizePreLaunchAborted(recPath, rec)
		return nil, err
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		_ = gateR.Close()
		_ = gateW.Close()
		_ = holdFile.Close()
		_ = r.finalizePreLaunchAborted(recPath, rec)
		return nil, err
	}

	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		_ = gateR.Close()
		_ = gateW.Close()
		_ = errR.Close()
		_ = errW.Close()
		_ = holdFile.Close()
		_ = r.finalizePreLaunchAborted(recPath, rec)
		return nil, err
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		_ = gateR.Close()
		_ = gateW.Close()
		_ = errR.Close()
		_ = errW.Close()
		_ = holdFile.Close()
		_ = r.finalizePreLaunchAborted(recPath, rec)
		return nil, err
	}

	cmd := exec.Command(executable, coopExecArg)
	cmd.Dir = r.spec.Workspace
	cmd.Env = env
	single := len(r.commandPrefix) != 0
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: !single, Setsid: single}
	output, diagnostic := &boundedOutput{}, &boundedOutput{}
	cmd.Stdout, cmd.Stderr = stdoutW, stderrW
	cmd.ExtraFiles = []*os.File{gateR, errW, holdFile}

	if err := cmd.Start(); err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		_ = stderrR.Close()
		_ = stderrW.Close()
		_ = gateR.Close()
		_ = gateW.Close()
		_ = errR.Close()
		_ = errW.Close()
		_ = holdFile.Close()
		_ = r.finalizePreLaunchAborted(recPath, rec)
		return nil, fmt.Errorf("start cooperative worker helper: %w", err)
	}
	_ = stdoutW.Close()
	_ = stderrW.Close()
	_ = gateR.Close()
	_ = errW.Close()
	_ = holdFile.Close()

	pipeDone := make(chan struct{})
	go func() {
		defer close(pipeDone)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = io.Copy(output, stdoutR)
		}()
		go func() {
			defer wg.Done()
			_, _ = io.Copy(diagnostic, stderrR)
		}()
		wg.Wait()
	}()
	drainPipes := func(grace time.Duration) {
		if grace > 0 {
			timer := time.NewTimer(grace)
			select {
			case <-pipeDone:
				timer.Stop()
				_ = stdoutR.Close()
				_ = stderrR.Close()
				return
			case <-timer.C:
			}
		}
		_ = stdoutR.SetReadDeadline(time.Now())
		_ = stderrR.SetReadDeadline(time.Now())
		_ = stdoutR.Close()
		_ = stderrR.Close()
		<-pipeDone
	}

	pid := cmd.Process.Pid
	pgid := pid

	// Helper is blocked on gateR and has not executed work yet.
	// Record its exact PID, PGID, and kernel start time durably before releasing gate.
	startTime, err := r.procTime(pid)
	if err != nil {
		_ = gateW.Close()
		_ = errR.Close()
		_ = r.killFn(-pgid, unix.SIGKILL)
		_, _ = cmd.Process.Wait()
		if r.reapProcessGroup(pgid, 3*time.Second) == nil && r.holdExistsAndUnlocked(d.Unit) {
			_ = r.finalizePreLaunchAborted(recPath, rec)
		} else {
			keepTemp = true
		}
		drainPipes(0)
		return nil, fmt.Errorf("capture cooperative worker start time: %w", err)
	}

	rec.State = coopStateRunning
	rec.PID = pid
	rec.PGID = pgid
	rec.StartRecorded = true
	rec.StartSec = startTime.Sec
	rec.StartUsec = startTime.Usec

	if err := r.writeRecordAtomic(recPath, rec); err != nil {
		_ = gateW.Close()
		_ = errR.Close()
		_ = r.killFn(-pgid, unix.SIGKILL)
		_, _ = cmd.Process.Wait()
		if r.reapProcessGroup(pgid, 3*time.Second) == nil && r.holdExistsAndUnlocked(d.Unit) {
			_ = r.finalizePreLaunchAborted(recPath, rec)
		} else {
			keepTemp = true
		}
		drainPipes(0)
		return nil, fmt.Errorf("persist running unit record: %w", err)
	}

	// If canceled or stopped while preparing, abort before releasing gate so work never runs.
	if err := runCtx.Err(); err != nil {
		_ = gateW.Close()
		_ = errR.Close()
		_ = r.killFn(-pgid, unix.SIGKILL)
		_, _ = cmd.Process.Wait()
		if r.reapProcessGroup(pgid, 3*time.Second) == nil && r.holdExistsAndUnlocked(d.Unit) {
			_ = r.finalizePreLaunchAborted(recPath, rec)
		} else {
			keepTemp = true
		}
		drainPipes(0)
		return nil, err
	}

	stopWatch := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-runCtx.Done():
			_ = r.killFn(-pgid, unix.SIGKILL)
		case <-stopWatch:
		}
	}()

	payload, err := json.Marshal(coopExecRequest{
		SingleProcess: single,
		Command:       append(append([]string(nil), r.commandPrefix...), r.spec.Command...),
		Env:           env,
		Dir:           r.spec.Workspace,
	})
	if err != nil {
		_ = gateW.Close()
		_ = errR.Close()
		close(stopWatch)
		<-watchDone
		_ = r.killFn(-pgid, unix.SIGKILL)
		_, _ = cmd.Process.Wait()
		if r.reapProcessGroup(pgid, 3*time.Second) == nil && r.holdExistsAndUnlocked(d.Unit) {
			_ = r.finalizePreLaunchAborted(recPath, rec)
		} else {
			keepTemp = true
		}
		drainPipes(0)
		return nil, err
	}
	payload = append(payload, '\n', 'G')
	_, writeErr := gateW.Write(payload)
	_ = gateW.Close()

	execErrBytes, _ := io.ReadAll(io.LimitReader(errR, 4096))
	_ = errR.Close()

	// Wait directly on the helper process (without waiting for pipe EOF) so any
	// background orphans in pgid that inherited stdout/stderr are reaped
	// immediately instead of stalling for a WaitDelay window.
	procState, waitErr := cmd.Process.Wait()
	if waitErr == nil && !procState.Success() {
		waitErr = &exec.ExitError{ProcessState: procState}
	}
	close(stopWatch)
	<-watchDone

	// Ensure no descendants survive inside the process group BEFORE draining
	// stdout/stderr pipes, then check for detached survivors outside pgid.
	if reapErr := r.reapProcessGroup(pgid, 5*time.Second); reapErr != nil {
		drainPipes(0)
		keepTemp = true
		return nil, fmt.Errorf("cooperative worker survivors remained in pgid %d: %w", pgid, reapErr)
	}
	drainPipes(250 * time.Millisecond)
	if detErr := r.verifyNoDetachedSurvivors(rec); detErr != nil {
		keepTemp = true
		return nil, fmt.Errorf("cooperative worker detached survivors remained for %s: %w", d.Unit, detErr)
	}
	if err := r.finalizeStoppedRecord(recPath, rec); err != nil {
		keepTemp = true
		return nil, fmt.Errorf("persist stopped unit record: %w", err)
	}

	if err := runCtx.Err(); err != nil {
		return nil, err
	}
	if len(execErrBytes) > 0 {
		return nil, fmt.Errorf("cooperative worker launch failed: %s", strings.TrimSpace(string(execErrBytes)))
	}
	if writeErr != nil && waitErr == nil {
		return nil, writeErr
	}
	if waitErr != nil {
		return nil, fmt.Errorf("cooperative worker: %w%s", waitErr, diagnostic.summary())
	}
	return output.Bytes(), nil
}

func (r *coopRunner) Stop(ctx context.Context, unit string) error {
	if err := leaseworker.ValidateUnit(unit); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := os.Stat(r.stateDir)
	if err != nil || !info.IsDir() {
		return fmt.Errorf("cooperative state directory unavailable: %w", err)
	}

	// If this process is actively running the unit, cancel it and wait for its
	// Run cleanup to complete before performing the authoritative disk/OS check.
	r.mu.Lock()
	au := r.active[unit]
	r.mu.Unlock()
	if au != nil {
		au.cancel()
		select {
		case <-au.done:
		case <-ctx.Done():
			return fmt.Errorf("waiting for in-process stop of %s: %w", unit, ctx.Err())
		}
	}

	bootID, err := r.bootID()
	if err != nil {
		return fmt.Errorf("read host boot identity: %w", err)
	}
	if err := validateBootID(bootID); err != nil {
		return fmt.Errorf("read host boot identity: %w", err)
	}
	recPath := r.recordPath(unit)

	data, err := os.ReadFile(recPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// A missing tracking record is ambiguous (lost stateDir vs never
			// launched). Fail closed rather than permitting capacity release.
			return fmt.Errorf("missing durable tracking record for %s: cannot conclusively confirm no surviving workers", unit)
		}
		return fmt.Errorf("read unit tracking record for %s: %w", unit, err)
	}

	var rec unitRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return fmt.Errorf("corrupted unit tracking record for %s: %w", unit, err)
	}
	if rec.Version != coopStateVersion || rec.Unit != unit {
		return fmt.Errorf("invalid unit tracking record for %s", unit)
	}
	if err := validateBootID(rec.BootID); err != nil {
		return fmt.Errorf("invalid unit tracking record boot_id for %s: %w", unit, err)
	}
	if rec.Digest == "" || rec.Digest != rec.computeDigest() {
		return fmt.Errorf("corrupted unit tracking record checksum for %s", unit)
	}

	switch rec.State {
	case coopStateStopped:
		// Ensure stateDir is durably synced before unlinking any leftover .hold
		// or returning nil, covering retries after a post-rename or post-unlink
		// directory sync failure.
		if err := r.syncDirFn(r.stateDir); err != nil {
			return fmt.Errorf("sync stopped unit record for %s: %w", unit, err)
		}
		if err := r.removeHoldIfUnlocked(unit); err != nil {
			return fmt.Errorf("cannot verify stopped unit %s: %w", unit, err)
		}
		if err := r.removeAbortProofIfPresent(unit); err != nil {
			return fmt.Errorf("clean abort proof for %s: %w", unit, err)
		}
		safeRemoveTempDir(rec.TempDir)
		return nil

	case coopStatePending:
		if !sameBootID(rec.BootID, bootID) {
			if err := r.ensureHoldUnlocked(unit); err != nil {
				return fmt.Errorf("cannot finalize rebooted unit %s: %w", unit, err)
			}
			if err := r.finalizeStoppedRecord(recPath, rec); err != nil {
				return fmt.Errorf("finalize rebooted unit %s: %w", unit, err)
			}
			if err := r.removeAbortProofIfPresent(unit); err != nil {
				return fmt.Errorf("clean abort proof for %s: %w", unit, err)
			}
			safeRemoveTempDir(rec.TempDir)
			return nil
		}
		if r.hasValidPreLaunchAbortProof(unit, rec.BootID, rec.Fence) {
			if !r.holdExistsAndUnlocked(unit) {
				return fmt.Errorf("cannot finalize pre-launch aborted unit %s: hold lock missing or still held by live process", unit)
			}
			if err := r.finalizeStoppedRecord(recPath, rec); err != nil {
				return fmt.Errorf("finalize pre-launch aborted unit %s: %w", unit, err)
			}
			if err := r.removeAbortProofIfPresent(unit); err != nil {
				return fmt.Errorf("clean abort proof for %s: %w", unit, err)
			}
			safeRemoveTempDir(rec.TempDir)
			return nil
		}
		// A prior process crashed after reserving the unit but before
		// recording child PID/PGID. Fail closed on ambiguity.
		return fmt.Errorf("ambiguous unit state for %s: launch did not complete durable PID tracking before restart", unit)

	case coopStateRunning:
		if rec.PID <= 1 || rec.PGID != rec.PID || !rec.StartRecorded || rec.TempDir == "" {
			return fmt.Errorf("ambiguous running unit record for %s: incomplete process identity", unit)
		}
		if !sameBootID(rec.BootID, bootID) {
			// Host rebooted since launch; verify no current-boot process holds
			// the lock file before finalizing as stopped (persist stopped before unlink).
			if err := r.ensureHoldUnlocked(unit); err != nil {
				return fmt.Errorf("cannot finalize rebooted unit %s: %w", unit, err)
			}
			if err := r.finalizeStoppedRecord(recPath, rec); err != nil {
				return fmt.Errorf("finalize rebooted unit %s: %w", unit, err)
			}
			safeRemoveTempDir(rec.TempDir)
			return nil
		}
		if err := r.stopRunningRecord(ctx, rec); err != nil {
			return err
		}
		if err := r.finalizeStoppedRecord(recPath, rec); err != nil {
			return fmt.Errorf("persist stopped record for %s: %w", unit, err)
		}
		safeRemoveTempDir(rec.TempDir)
		return nil

	default:
		return fmt.Errorf("unknown unit tracking state %q for %s", rec.State, unit)
	}
}

func (r *coopRunner) stopRunningRecord(ctx context.Context, rec unitRecord) error {
	euid := uint32(os.Geteuid())
	recordedStart := rec.startTime()
	authenticatedPGID := false

	// Phase 1: Stop and confirm empty original process group (strictly requiring
	// the recorded PGID leader to authenticate ownership before signaling).
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("cannot confirm stop of %s (pgid %d): %w", rec.Unit, rec.PGID, err)
		}

		err := r.killFn(-rec.PGID, 0)
		if errors.Is(err, unix.ESRCH) {
			break
		}
		if err != nil && !errors.Is(err, unix.EPERM) {
			return fmt.Errorf("cannot verify process group %d for %s: %w", rec.PGID, rec.Unit, err)
		}

		procs, lErr := r.listPgrp(rec.PGID)
		if lErr != nil {
			if err != nil {
				return fmt.Errorf("cannot verify process group %d for %s: %w", rec.PGID, rec.Unit, err)
			}
			return fmt.Errorf("inspect process group %d for %s: %w", rec.PGID, rec.Unit, lErr)
		}
		if len(procs) == 0 {
			timer := time.NewTimer(20 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
			continue
		}

		leaderFound := false
		for _, p := range procs {
			if p.UID != euid {
				return fmt.Errorf("ambiguous process group %d for %s: uid mismatch (%d != %d)", rec.PGID, rec.Unit, p.UID, euid)
			}
			if p.PID == rec.PID {
				if p.StartTime != recordedStart {
					return fmt.Errorf("ambiguous process identity for %s: pid %d start time mismatch (possible PID reuse)", rec.Unit, rec.PID)
				}
				leaderFound = true
			} else if p.StartTime.before(recordedStart) {
				return fmt.Errorf("ambiguous process group %d for %s: member pid %d predates launch", rec.PGID, rec.Unit, p.PID)
			}
		}
		if !authenticatedPGID && !leaderFound {
			return fmt.Errorf("ambiguous process group %d for %s: recorded leader pid %d is absent", rec.PGID, rec.Unit, rec.PID)
		}
		authenticatedPGID = true

		if kErr := r.killFn(-rec.PGID, unix.SIGKILL); kErr != nil && !errors.Is(kErr, unix.ESRCH) && !errors.Is(kErr, unix.EPERM) {
			return fmt.Errorf("kill process group %d for %s: %w", rec.PGID, rec.Unit, kErr)
		}

		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}

	// Phase 2: Detect and kill any detached (setsid/setpgid) descendants
	// authenticated via the unique per-unit temp-dir env marker, and require
	// conclusive non-blocking exclusive flock on the per-unit hold file.
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("cannot confirm detached survivors stopped for %s: %w", rec.Unit, err)
		}

		tagged, err := r.findTagged(rec.TempDir, recordedStart)
		if err != nil {
			return fmt.Errorf("scan detached survivors for %s: %w", rec.Unit, err)
		}
		for _, p := range tagged {
			if p.UID != euid {
				return fmt.Errorf("ambiguous tagged process %d for %s: uid mismatch", p.PID, rec.Unit)
			}
			if kErr := r.killFn(p.PID, unix.SIGKILL); kErr != nil && !errors.Is(kErr, unix.ESRCH) {
				return fmt.Errorf("kill detached survivor pid %d for %s: %w", p.PID, rec.Unit, kErr)
			}
		}

		holdFree, holdErr := r.checkHoldLockFree(rec.Unit)
		if holdErr != nil {
			return fmt.Errorf("verify unit hold lock for %s: %w", rec.Unit, holdErr)
		}
		if len(tagged) == 0 && holdFree {
			return nil
		}

		timer := time.NewTimer(20 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (r *coopRunner) verifyNoDetachedSurvivors(rec unitRecord) error {
	holdFree, err := r.checkHoldLockFree(rec.Unit)
	if err != nil {
		return err
	}
	if !holdFree {
		return errors.New("detached survivor still holds inherited unit flock")
	}
	tagged, err := r.findTagged(rec.TempDir, rec.startTime())
	if err != nil {
		return err
	}
	if len(tagged) > 0 {
		return fmt.Errorf("found %d detached survivor process(es) with unit environment", len(tagged))
	}
	return nil
}

func (r *coopRunner) checkHoldLockFree(unit string) (bool, error) {
	f, err := os.OpenFile(r.holdPath(unit), os.O_RDWR, 0)
	if err != nil {
		return false, err
	}
	defer f.Close()
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return false, nil
		}
		return false, err
	}
	_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
	return true, nil
}

func (r *coopRunner) reapProcessGroup(pgid int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	euid := uint32(os.Geteuid())
	for {
		err := r.killFn(-pgid, unix.SIGKILL)
		if errors.Is(err, unix.ESRCH) {
			return nil
		}
		if err != nil {
			if !errors.Is(err, unix.EPERM) {
				return err
			}
			// On macOS XNU, kill(-pgid, SIGKILL) can transiently return EPERM
			// while killed descendants in the process group are in P_WEXIT/SZOMB
			// teardown awaiting reap. Verify no foreign-UID process owns pgid
			// and keep waiting until kill(-pgid, 0) conclusively returns ESRCH.
			procs, lErr := r.listPgrp(pgid)
			if lErr != nil {
				return err
			}
			for _, p := range procs {
				if p.UID != euid {
					return err
				}
			}
		}
		if errors.Is(r.killFn(-pgid, 0), unix.ESRCH) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for pgid %d to exit", pgid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func sanitizedCoopEnv(tmpDir string) []string {
	return []string{
		"PATH=/usr/bin:/bin",
		"HOME=" + tmpDir,
		"TMPDIR=" + tmpDir,
		"LANG=C",
		"LC_ALL=C",
	}
}

func writeRecordExclusive(path string, rec unitRecord) error {
	_, err := writeRecordExclusiveWithSync(path, rec, syncDir)
	return err
}

func writeRecordExclusiveWithSync(path string, rec unitRecord, syncFn func(string) error) (bool, error) {
	rec.Digest = rec.computeDigest()
	data, err := json.Marshal(rec)
	if err != nil {
		return false, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return false, err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return true, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return true, err
	}
	if err := f.Close(); err != nil {
		return true, err
	}
	if err := syncFn(filepath.Dir(path)); err != nil {
		return true, err
	}
	return true, nil
}

func writeRecordAtomicWithHooks(path string, rec unitRecord, renameFn func(string, string) error, syncFn func(string) error) error {
	rec.Digest = rec.computeDigest()
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".unit-tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0600); err != nil {
		cleanup()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := renameFn(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return syncFn(dir)
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = f.Sync()
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func safeRemoveTempDir(dir string) {
	if dir == "" {
		return
	}
	base := filepath.Base(dir)
	if !strings.HasPrefix(base, coopTempPrefix) {
		return
	}
	tmpRoot := filepath.Clean(os.TempDir())
	clean := filepath.Clean(dir)
	if !strings.HasPrefix(clean, tmpRoot+string(filepath.Separator)) {
		return
	}
	_ = os.RemoveAll(clean)
}
