//go:build darwin

package compute

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"golang.org/x/sys/unix"
)

func newIsolatedRunner(leaseworker.Spec, string) (Runner, error) {
	return nil, errors.New("linux-isolated runner requires Linux with systemd, cgroup v2 and bubblewrap")
}

// newCooperativeRunner enforces single-process session-leader execution with
// macOS Seatbelt (deny process-fork) directly inside NewRunner(spec, Cooperative, stateDir)
// so cooperative workers cannot fork or self-detach across cancellation or restart.
func newCooperativeRunner(spec leaseworker.Spec, stateDir string) (Runner, error) {
	r, err := newUnrestrictedCooperativeRunner(spec, stateDir)
	if err != nil {
		return nil, err
	}
	prefix := []string{"/usr/bin/sandbox-exec", "-p", "(version 1)(allow default)(deny process-fork)"}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	probe := func(command string, args ...string) error {
		a := append([]string{prefix[1], prefix[2], command}, args...)
		cmd := exec.CommandContext(ctx, prefix[0], a...)
		cmd.Env = []string{"PATH=/bin:/usr/bin"}
		return cmd.Run()
	}
	if err := probe("/usr/bin/true"); err != nil {
		return nil, err
	}
	err = probe("/bin/sh", "-c", "/usr/bin/true & wait")
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() <= 0 || ctx.Err() != nil {
		return nil, errors.New("unable to verify cooperative child-process restriction")
	}
	r.commandPrefix = prefix
	return r, nil
}

func hostBootID() (string, error) {
	id, err := unix.Sysctl("kern.bootsessionuuid")
	if err != nil {
		return "", err
	}
	id = strings.TrimSpace(id)
	if id == "" {
		return "", errors.New("empty kern.bootsessionuuid")
	}
	return id, nil
}

func hostProcessStartTime(pid int) (procTime, error) {
	if pid <= 0 {
		return procTime{}, fmt.Errorf("invalid pid %d", pid)
	}
	kp, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
	if err != nil {
		return procTime{}, err
	}
	return procTime{
		Sec:  int64(kp.Proc.P_starttime.Sec),
		Usec: int64(kp.Proc.P_starttime.Usec),
	}, nil
}

func hostListProcessGroup(pgid int) ([]procInfo, error) {
	if pgid <= 0 {
		return nil, fmt.Errorf("invalid pgid %d", pgid)
	}
	kps, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pgid)
	if err != nil {
		if errors.Is(err, unix.ESRCH) || errors.Is(err, unix.ENOENT) {
			return nil, nil
		}
		return nil, err
	}
	var out []procInfo
	for _, kp := range kps {
		if int(kp.Eproc.Pgid) != pgid {
			continue
		}
		out = append(out, procInfo{
			PID:  int(kp.Proc.P_pid),
			PGID: int(kp.Eproc.Pgid),
			UID:  kp.Eproc.Ucred.Uid,
			StartTime: procTime{
				Sec:  int64(kp.Proc.P_starttime.Sec),
				Usec: int64(kp.Proc.P_starttime.Usec),
			},
		})
	}
	return out, nil
}

// hostFindTaggedProcesses scans same-UID processes started at or after minStart
// whose KERN_PROCARGS2 environment contains the unique per-unit temp dir marker
// (catching detached setsid/setpgid descendants even if they closed inherited fds).
func hostFindTaggedProcesses(tmpDir string, minStart procTime) ([]procInfo, error) {
	if tmpDir == "" {
		return nil, errors.New("empty temp dir marker")
	}
	euid := os.Geteuid()
	selfPID := os.Getpid()
	kps, err := unix.SysctlKinfoProcSlice("kern.proc.uid", euid)
	if err != nil {
		return nil, err
	}
	homeTarget := []byte("HOME=" + tmpDir)
	tmpTarget := []byte("TMPDIR=" + tmpDir)
	var matches []procInfo
	for _, kp := range kps {
		pid := int(kp.Proc.P_pid)
		if pid <= 1 || pid == selfPID {
			continue
		}
		if kp.Eproc.Ucred.Uid != uint32(euid) {
			continue
		}
		st := procTime{
			Sec:  int64(kp.Proc.P_starttime.Sec),
			Usec: int64(kp.Proc.P_starttime.Usec),
		}
		if st.before(minStart) {
			continue
		}
		raw, err := unix.SysctlRaw("kern.procargs2", pid)
		if err != nil {
			continue
		}
		if darwinProcArgs2HasEnv(raw, homeTarget, tmpTarget) {
			matches = append(matches, procInfo{
				PID:       pid,
				PGID:      int(kp.Eproc.Pgid),
				UID:       kp.Eproc.Ucred.Uid,
				StartTime: st,
			})
		}
	}
	return matches, nil
}

func darwinProcArgs2HasEnv(raw []byte, targets ...[]byte) bool {
	if len(raw) < 4 {
		return false
	}
	argc := int(binary.NativeEndian.Uint32(raw[:4]))
	if argc < 0 || argc > 1<<20 {
		return false
	}
	i := 4
	// Skip exec_path C string.
	nul := bytes.IndexByte(raw[i:], 0)
	if nul < 0 {
		return false
	}
	i += nul + 1
	// Skip NUL alignment padding after exec_path.
	for i < len(raw) && raw[i] == 0 {
		i++
	}
	// Skip argc argv strings.
	for a := 0; a < argc; a++ {
		if i >= len(raw) {
			return false
		}
		nul := bytes.IndexByte(raw[i:], 0)
		if nul < 0 {
			return false
		}
		i += nul + 1
	}
	// Remaining NUL-delimited entries are environment KEY=VALUE strings.
	for i < len(raw) {
		end := bytes.IndexByte(raw[i:], 0)
		var entry []byte
		if end < 0 {
			entry = raw[i:]
			i = len(raw)
		} else {
			entry = raw[i : i+end]
			i += end + 1
		}
		if len(entry) == 0 {
			continue
		}
		for _, target := range targets {
			if bytes.Equal(entry, target) {
				return true
			}
		}
	}
	return false
}
