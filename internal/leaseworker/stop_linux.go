//go:build linux

package leaseworker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

type systemdOps struct {
	stop              func(ctx context.Context, unit string) error
	kill              func(ctx context.Context, unit string) error
	show              func(ctx context.Context, unit string) (string, error)
	resetFailed       func(ctx context.Context, unit string) error
	verifyCgroupV2    func() error
	cgroupRoot        string
	userCgroupSubtree func(ctx context.Context) (string, error)
	pollInterval      time.Duration
}

func defaultSystemdOps() systemdOps {
	runSystemctl := func(ctx context.Context, args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, "/usr/bin/systemctl", append([]string{"--user"}, args...)...)
		var out, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &stderr
		if err := cmd.Run(); err != nil {
			msg := strings.TrimSpace(stderr.String())
			if msg != "" {
				return out.String(), fmt.Errorf("systemctl %s: %w (%s)", strings.Join(args, " "), err, msg)
			}
			return out.String(), fmt.Errorf("systemctl %s: %w", strings.Join(args, " "), err)
		}
		return out.String(), nil
	}
	const cgroupRoot = "/sys/fs/cgroup"
	return systemdOps{
		stop: func(ctx context.Context, unit string) error {
			_, err := runSystemctl(ctx, "stop", unit)
			return err
		},
		kill: func(ctx context.Context, unit string) error {
			_, err := runSystemctl(ctx, "kill", "--kill-whom=all", "--signal=SIGKILL", unit)
			return err
		},
		show: func(ctx context.Context, unit string) (string, error) {
			return runSystemctl(ctx, "show", "--no-pager",
				"--property=LoadState,ActiveState,SubState,ControlGroup,MainPID,ExecMainPID", unit)
		},
		resetFailed: func(ctx context.Context, unit string) error {
			_, err := runSystemctl(ctx, "reset-failed", unit)
			return err
		},
		verifyCgroupV2: func() error {
			var fsStat unix.Statfs_t
			if err := unix.Statfs(cgroupRoot, &fsStat); err != nil {
				return fmt.Errorf("stat cgroup v2 root %s: %w", cgroupRoot, err)
			}
			if fsStat.Type != unix.CGROUP2_SUPER_MAGIC {
				return fmt.Errorf("%s is not a mounted cgroup v2 filesystem", cgroupRoot)
			}
			return nil
		},
		cgroupRoot: cgroupRoot,
		userCgroupSubtree: func(ctx context.Context) (string, error) {
			return defaultUserCgroupSubtree(ctx, cgroupRoot, runSystemctl)
		},
		pollInterval: 50 * time.Millisecond,
	}
}

func defaultUserCgroupSubtree(ctx context.Context, cgroupRoot string, runSystemctl func(context.Context, ...string) (string, error)) (string, error) {
	// Ask the user systemd manager authoritatively for its own root slice cgroup.
	if runSystemctl != nil {
		if out, err := runSystemctl(ctx, "show", "--no-pager", "--property=ControlGroup", "--", "-.slice"); err == nil {
			for _, rawLine := range strings.Split(out, "\n") {
				if cg, ok := strings.CutPrefix(strings.TrimSpace(rawLine), "ControlGroup="); ok && cg != "" {
					clean := path.Clean(cg)
					if path.IsAbs(clean) && !strings.HasPrefix(clean, "/..") && clean != "/" {
						return filepath.Join(cgroupRoot, strings.TrimPrefix(clean, "/")), nil
					}
				}
			}
		}
	}
	// Fallback: derive strictly from our own unified cgroup v2 user@<uid>.service path.
	uid := os.Geteuid()
	marker := fmt.Sprintf("user@%d.service", uid)
	data, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", fmt.Errorf("cannot locate user systemd cgroup subtree: %w", err)
	}
	trimmed := strings.TrimSpace(string(data))
	if strings.ContainsAny(trimmed, "\n\r") {
		return "", errors.New("cannot locate unified cgroup v2 user subtree")
	}
	cgPath, ok := strings.CutPrefix(trimmed, "0::")
	if !ok || !path.IsAbs(cgPath) {
		return "", errors.New("process is not in a unified cgroup v2 hierarchy")
	}
	idx := strings.Index(cgPath, marker)
	if idx < 0 {
		return "", fmt.Errorf("cannot locate %s in /proc/self/cgroup", marker)
	}
	prefix := path.Clean(cgPath[:idx+len(marker)])
	if !path.IsAbs(prefix) || strings.HasPrefix(prefix, "/..") || prefix == "/" {
		return "", fmt.Errorf("invalid user cgroup prefix %q", prefix)
	}
	return filepath.Join(cgroupRoot, strings.TrimPrefix(prefix, "/")), nil
}

// StopUnit stops a pre-recorded transient unit and returns nil ONLY when both
// systemd and a verified visible cgroup v2 hierarchy conclusively show zero
// surviving processes (including across coordinator restarts).
func StopUnit(ctx context.Context, unit string) error {
	return stopUnitWithOps(ctx, unit, defaultSystemdOps())
}

func stopUnitWithOps(ctx context.Context, unit string, ops systemdOps) error {
	if err := ValidateUnit(unit); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if ops.verifyCgroupV2 == nil || ops.userCgroupSubtree == nil || ops.show == nil {
		return errors.New("incomplete systemd/cgroup verification configuration")
	}
	if ops.pollInterval <= 0 {
		ops.pollInterval = 50 * time.Millisecond
	}

	stopSent := false
	var lastReason string
	for {
		if err := ctx.Err(); err != nil {
			if lastReason != "" {
				return fmt.Errorf("cannot confirm stop of %s (%s): %w", unit, lastReason, err)
			}
			return fmt.Errorf("cannot confirm stop of %s: %w", unit, err)
		}

		if err := ops.verifyCgroupV2(); err != nil {
			return fmt.Errorf("verify cgroup v2 visibility for %s: %w", unit, err)
		}

		showOut, err := ops.show(ctx, unit)
		if err != nil {
			return fmt.Errorf("query systemd state for %s: %w", unit, err)
		}
		st, err := parseSystemdShow(showOut)
		if err != nil {
			return fmt.Errorf("parse systemd state for %s: %w", unit, err)
		}

		populatedDirs, err := findPopulatedUnitCgroups(ctx, ops, unit, st.ControlGroup)
		if err != nil {
			return fmt.Errorf("inspect cgroups for %s: %w", unit, err)
		}

		if systemdUnitInactive(st) && len(populatedDirs) == 0 {
			if st.ActiveState == "failed" && ops.resetFailed != nil {
				_ = ops.resetFailed(ctx, unit)
			}
			return nil
		}

		if !systemdUnitInactive(st) {
			lastReason = fmt.Sprintf("load=%s active=%s sub=%s main_pid=%s", st.LoadState, st.ActiveState, st.SubState, st.MainPID)
		} else {
			lastReason = fmt.Sprintf("cgroup still populated (%d dir(s))", len(populatedDirs))
		}

		if !stopSent {
			_ = ops.stop(ctx, unit)
			stopSent = true
		} else {
			_ = ops.kill(ctx, unit)
		}
		for _, dir := range populatedDirs {
			// Best-effort cgroup v2 direct kill when supported by kernel.
			_ = os.WriteFile(filepath.Join(dir, "cgroup.kill"), []byte("1"), 0)
		}

		timer := time.NewTimer(ops.pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
}

func findPopulatedUnitCgroups(ctx context.Context, ops systemdOps, unit, controlGroup string) ([]string, error) {
	seen := make(map[string]bool)
	var candidates []string
	addCandidate := func(dir string) {
		clean := filepath.Clean(dir)
		if !seen[clean] {
			seen[clean] = true
			candidates = append(candidates, clean)
		}
	}

	if controlGroup != "" {
		cleanCG := path.Clean(controlGroup)
		if !path.IsAbs(cleanCG) || strings.HasPrefix(cleanCG, "/..") || cleanCG == "/" {
			return nil, fmt.Errorf("invalid systemd ControlGroup %q", controlGroup)
		}
		addCandidate(filepath.Join(ops.cgroupRoot, strings.TrimPrefix(cleanCG, "/")))
	}

	subtree, err := ops.userCgroupSubtree(ctx)
	if err != nil {
		return nil, err
	}
	if subtree == "" {
		return nil, errors.New("empty user cgroup subtree")
	}
	subtree = filepath.Clean(subtree)
	info, err := os.Stat(subtree)
	if err != nil {
		return nil, fmt.Errorf("user cgroup subtree %q unavailable: %w", subtree, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("user cgroup subtree %q is not a directory", subtree)
	}
	if _, err := os.Stat(filepath.Join(subtree, "cgroup.controllers")); err != nil {
		return nil, fmt.Errorf("user cgroup subtree %q missing cgroup.controllers: %w", subtree, err)
	}

	walkErr := filepath.WalkDir(subtree, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			// Only ignore disappearing descendant units mid-walk; never ignore
			// errors on the user cgroup subtree root itself.
			if p != subtree && errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() && d.Name() == unit {
			addCandidate(p)
		}
		return nil
	})
	if walkErr != nil {
		return nil, walkErr
	}

	var populated []string
	for _, dir := range candidates {
		events, errEvents := os.ReadFile(filepath.Join(dir, "cgroup.events"))
		procs, errProcs := os.ReadFile(filepath.Join(dir, "cgroup.procs"))
		if errors.Is(errEvents, os.ErrNotExist) && errors.Is(errProcs, os.ErrNotExist) {
			// Only treat the unit cgroup as absent if the directory itself has
			// disappeared; an existing directory missing both occupancy files is
			// ambiguous cgroup visibility and must fail closed.
			_, statErr := os.Stat(dir)
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			if statErr != nil {
				return nil, fmt.Errorf("stat unit cgroup directory %q: %w", dir, statErr)
			}
			return nil, fmt.Errorf("unit cgroup directory %q exists without cgroup.events or cgroup.procs", dir)
		}
		if errEvents != nil {
			if errors.Is(errEvents, os.ErrNotExist) {
				// One file vanished mid-teardown while the other still existed;
				// treat as not yet conclusively gone so the caller retries.
				populated = append(populated, dir)
				continue
			}
			return nil, errEvents
		}
		if errProcs != nil {
			if errors.Is(errProcs, os.ErrNotExist) {
				populated = append(populated, dir)
				continue
			}
			return nil, errProcs
		}
		if !cgroupEmpty(string(events), string(procs)) {
			populated = append(populated, dir)
		}
	}
	return populated, nil
}
