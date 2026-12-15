//go:build linux

package compute

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/internal/leaseworker"
)

const isolatedProbeTimeout = 15 * time.Second

// Hooks for Linux unit tests without invoking live host systemd/bwrap.
var (
	linuxProbeFn    = leaseworker.Probe
	linuxRunUnitFn  = leaseworker.RunUnit
	linuxStopUnitFn = leaseworker.StopUnit
)

type isolatedUnitState struct {
	mu      sync.Mutex
	cancel  context.CancelFunc
	done    chan struct{}
	started bool
	stopped bool
}

type isolatedRunner struct {
	spec     leaseworker.Spec
	now      func() time.Time
	runUnit  func(context.Context, string, leaseworker.Spec, string, time.Time) (string, error)
	stopUnit func(context.Context, string) error

	mu    sync.Mutex
	units map[string]*isolatedUnitState
}

func newIsolatedRunner(spec leaseworker.Spec, stateDir string) (Runner, error) {
	if _, err := validateStateDir(stateDir, spec.Workspace, false); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), isolatedProbeTimeout)
	defer cancel()
	if err := linuxProbeFn(ctx, spec); err != nil {
		return nil, fmt.Errorf("validate linux-isolated profile: %w", err)
	}
	return &isolatedRunner{
		spec:     spec,
		now:      time.Now,
		runUnit:  linuxRunUnitFn,
		stopUnit: linuxStopUnitFn,
		units:    make(map[string]*isolatedUnitState),
	}, nil
}

func (r *isolatedRunner) unitState(unit string) *isolatedUnitState {
	r.mu.Lock()
	defer r.mu.Unlock()
	u, ok := r.units[unit]
	if !ok {
		u = &isolatedUnitState{}
		r.units[unit] = u
	}
	return u
}

func (r *isolatedRunner) Run(ctx context.Context, d Decision) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	deadline, err := validateDecisionContext(ctx, d, r.spec, Isolated, r.now())
	if err != nil {
		return nil, err
	}

	u := r.unitState(d.Unit)
	u.mu.Lock()
	if u.stopped {
		u.mu.Unlock()
		return nil, fmt.Errorf("unit %s was already stopped", d.Unit)
	}
	if u.started {
		u.mu.Unlock()
		return nil, fmt.Errorf("unit %s already launched", d.Unit)
	}
	runCtx, cancel := context.WithDeadline(ctx, deadline)
	done := make(chan struct{})
	u.started = true
	u.cancel = cancel
	u.done = done
	u.mu.Unlock()

	defer func() {
		cancel()
		u.mu.Lock()
		u.cancel = nil
		u.mu.Unlock()
		close(done)
	}()

	out, err := r.runUnit(runCtx, d.Unit, r.spec, r.spec.Workspace, deadline)
	if err != nil {
		return nil, err
	}
	return []byte(out), nil
}

func (r *isolatedRunner) Stop(ctx context.Context, unit string) error {
	if err := leaseworker.ValidateUnit(unit); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	u := r.unitState(unit)
	u.mu.Lock()
	u.stopped = true
	cancel, done := u.cancel, u.done
	u.mu.Unlock()

	if cancel != nil {
		cancel()
		select {
		case <-done:
		case <-ctx.Done():
			return fmt.Errorf("waiting for in-flight launch of %s to exit: %w", unit, ctx.Err())
		}
	}
	return r.stopUnit(ctx, unit)
}

func newCooperativeRunner(leaseworker.Spec, string) (Runner, error) {
	return nil, errors.New("cooperative runner requires macOS single-process enforcement; use linux-isolated on Linux")
}

func hostBootID() (string, error) {
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return "", err
	}
	id := strings.TrimSpace(string(data))
	if id == "" {
		return "", errors.New("empty /proc/sys/kernel/random/boot_id")
	}
	return id, nil
}

func parseLinuxProcStat(data string) (pgrp int, startTicks int64, err error) {
	idx := strings.LastIndexByte(data, ')')
	if idx < 0 || idx+1 >= len(data) {
		return 0, 0, errors.New("malformed proc stat")
	}
	fields := strings.Fields(data[idx+1:])
	if len(fields) < 20 {
		return 0, 0, errors.New("truncated proc stat")
	}
	pgrp, err = strconv.Atoi(fields[2])
	if err != nil {
		return 0, 0, err
	}
	startTicks, err = strconv.ParseInt(fields[19], 10, 64)
	if err != nil {
		return 0, 0, err
	}
	return pgrp, startTicks, nil
}

func hostProcessStartTime(pid int) (procTime, error) {
	if pid <= 0 {
		return procTime{}, fmt.Errorf("invalid pid %d", pid)
	}
	data, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return procTime{}, err
	}
	_, ticks, err := parseLinuxProcStat(string(data))
	if err != nil {
		return procTime{}, err
	}
	return procTime{Sec: ticks}, nil
}

func hostListProcessGroup(pgid int) ([]procInfo, error) {
	if pgid <= 0 {
		return nil, fmt.Errorf("invalid pgid %d", pgid)
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, err
	}
	var out []procInfo
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 0 {
			continue
		}
		procDir := filepath.Join("/proc", entry.Name())
		data, err := os.ReadFile(filepath.Join(procDir, "stat"))
		if err != nil {
			continue
		}
		pgrp, ticks, err := parseLinuxProcStat(string(data))
		if err != nil || pgrp != pgid {
			continue
		}
		info, err := os.Stat(procDir)
		if err != nil {
			continue
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return nil, errors.New("cannot inspect /proc process uid")
		}
		out = append(out, procInfo{
			PID:       pid,
			PGID:      pgrp,
			UID:       st.Uid,
			StartTime: procTime{Sec: ticks},
		})
	}
	return out, nil
}

func hostFindTaggedProcesses(tmpDir string, minStart procTime) ([]procInfo, error) {
	if tmpDir == "" {
		return nil, errors.New("empty temp dir marker")
	}
	euid := uint32(os.Geteuid())
	selfPID := os.Getpid()
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil, err
	}
	homeTarget := []byte("HOME=" + tmpDir)
	tmpTarget := []byte("TMPDIR=" + tmpDir)
	var matches []procInfo
	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid <= 1 || pid == selfPID {
			continue
		}
		procDir := filepath.Join("/proc", entry.Name())
		info, err := os.Stat(procDir)
		if err != nil {
			continue
		}
		st, ok := info.Sys().(*syscall.Stat_t)
		if !ok || st.Uid != euid {
			continue
		}
		statData, err := os.ReadFile(filepath.Join(procDir, "stat"))
		if err != nil {
			continue
		}
		pgrp, ticks, err := parseLinuxProcStat(string(statData))
		if err != nil {
			continue
		}
		pt := procTime{Sec: ticks}
		if pt.before(minStart) {
			continue
		}
		envData, err := os.ReadFile(filepath.Join(procDir, "environ"))
		if err != nil {
			continue
		}
		for _, item := range bytes.Split(envData, []byte{0}) {
			if bytes.Equal(item, homeTarget) || bytes.Equal(item, tmpTarget) {
				matches = append(matches, procInfo{
					PID:       pid,
					PGID:      pgrp,
					UID:       st.Uid,
					StartTime: pt,
				})
				break
			}
		}
	}
	return matches, nil
}
