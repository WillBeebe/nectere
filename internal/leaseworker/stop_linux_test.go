//go:build linux

package leaseworker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func makeFakeUserCgroupSubtree(t *testing.T, cgRoot string) string {
	t.Helper()
	userTree := filepath.Join(cgRoot, "user.slice/user-1000.slice/user@1000.service")
	if err := os.MkdirAll(userTree, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(userTree, "cgroup.controllers"), []byte("cpu memory pids\n"), 0600); err != nil {
		t.Fatal(err)
	}
	return userTree
}

func TestStopUnitWaitsForInactiveAndEmptyCgroup(t *testing.T) {
	unit := "nectere-lease-0123456789abcdef0123456789abcdef.service"
	cgRoot := t.TempDir()
	userTree := makeFakeUserCgroupSubtree(t, cgRoot)
	unitCG := filepath.Join(userTree, "app.slice", unit)
	if err := os.MkdirAll(unitCG, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(unitCG, "cgroup.events"), []byte("populated 1\nfrozen 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(unitCG, "cgroup.procs"), []byte("4242\n"), 0600); err != nil {
		t.Fatal(err)
	}

	var calls atomic.Int32
	var stopCalls, killCalls atomic.Int32
	ops := systemdOps{
		stop: func(context.Context, string) error {
			stopCalls.Add(1)
			return nil
		},
		kill: func(context.Context, string) error {
			killCalls.Add(1)
			_ = os.WriteFile(filepath.Join(unitCG, "cgroup.events"), []byte("populated 0\nfrozen 0\n"), 0600)
			_ = os.WriteFile(filepath.Join(unitCG, "cgroup.procs"), []byte(""), 0600)
			return nil
		},
		show: func(context.Context, string) (string, error) {
			n := calls.Add(1)
			if n == 1 {
				return "LoadState=loaded\nActiveState=active\nSubState=running\nControlGroup=/user.slice/user-1000.slice/user@1000.service/app.slice/" + unit + "\nMainPID=4242\n", nil
			}
			// Even after systemd says inactive, cgroup is still populated until kill runs.
			return "LoadState=loaded\nActiveState=inactive\nSubState=dead\nControlGroup=/user.slice/user-1000.slice/user@1000.service/app.slice/" + unit + "\nMainPID=0\n", nil
		},
		verifyCgroupV2:    func() error { return nil },
		cgroupRoot:        cgRoot,
		userCgroupSubtree: func(context.Context) (string, error) { return userTree, nil },
		pollInterval:      5 * time.Millisecond,
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := stopUnitWithOps(ctx, unit, ops); err != nil {
		t.Fatalf("stopUnitWithOps failed: %v", err)
	}
	if stopCalls.Load() != 1 || killCalls.Load() < 1 {
		t.Fatalf("expected stop=1 and kill>=1, got stop=%d kill=%d", stopCalls.Load(), killCalls.Load())
	}
}

func TestStopUnitFailsClosedOnLingeringCgroupEvenIfNotFound(t *testing.T) {
	unit := "nectere-lease-abcdef0123456789abcdef0123456789.service"
	cgRoot := t.TempDir()
	userTree := makeFakeUserCgroupSubtree(t, cgRoot)
	unitCG := filepath.Join(userTree, "app.slice", unit)
	if err := os.MkdirAll(unitCG, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(unitCG, "cgroup.events"), []byte("populated 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(unitCG, "cgroup.procs"), []byte("9999\n"), 0600); err != nil {
		t.Fatal(err)
	}

	ops := systemdOps{
		stop: func(context.Context, string) error { return nil },
		kill: func(context.Context, string) error { return nil },
		show: func(context.Context, string) (string, error) {
			return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nControlGroup=\nMainPID=0\n", nil
		},
		verifyCgroupV2:    func() error { return nil },
		cgroupRoot:        cgRoot,
		userCgroupSubtree: func(context.Context) (string, error) { return userTree, nil },
		pollInterval:      5 * time.Millisecond,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := stopUnitWithOps(ctx, unit, ops); err == nil {
		t.Fatal("StopUnit returned nil despite populated lingering cgroup")
	}
}

func TestStopUnitFailsClosedWhenSystemdOrCgroupV2Unavailable(t *testing.T) {
	unit := "nectere-lease-0123456789abcdef0123456789abcdef.service"
	cgRoot := t.TempDir()
	userTree := makeFakeUserCgroupSubtree(t, cgRoot)

	t.Run("systemctl_error", func(t *testing.T) {
		ops := systemdOps{
			stop:              func(context.Context, string) error { return errors.New("dbus unavailable") },
			kill:              func(context.Context, string) error { return errors.New("dbus unavailable") },
			show:              func(context.Context, string) (string, error) { return "", errors.New("dbus unavailable") },
			verifyCgroupV2:    func() error { return nil },
			cgroupRoot:        cgRoot,
			userCgroupSubtree: func(context.Context) (string, error) { return userTree, nil },
		}
		if err := stopUnitWithOps(context.Background(), unit, ops); err == nil {
			t.Fatal("StopUnit returned nil when systemctl show failed")
		}
	})

	t.Run("cgroupv2_not_mounted", func(t *testing.T) {
		ops := systemdOps{
			stop: func(context.Context, string) error { return nil },
			kill: func(context.Context, string) error { return nil },
			show: func(context.Context, string) (string, error) {
				return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nControlGroup=\nMainPID=0\n", nil
			},
			verifyCgroupV2:    func() error { return errors.New("not cgroup2") },
			cgroupRoot:        cgRoot,
			userCgroupSubtree: func(context.Context) (string, error) { return userTree, nil },
		}
		if err := stopUnitWithOps(context.Background(), unit, ops); err == nil {
			t.Fatal("StopUnit returned nil without verified cgroup v2")
		}
	})

	t.Run("missing_user_subtree", func(t *testing.T) {
		ops := systemdOps{
			stop: func(context.Context, string) error { return nil },
			kill: func(context.Context, string) error { return nil },
			show: func(context.Context, string) (string, error) {
				return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nControlGroup=\nMainPID=0\n", nil
			},
			verifyCgroupV2:    func() error { return nil },
			cgroupRoot:        cgRoot,
			userCgroupSubtree: func(context.Context) (string, error) { return filepath.Join(cgRoot, "nonexistent"), nil },
		}
		if err := stopUnitWithOps(context.Background(), unit, ops); err == nil {
			t.Fatal("StopUnit returned nil despite missing user cgroup subtree")
		}
	})

	t.Run("missing_cgroup_controllers", func(t *testing.T) {
		plainDir := filepath.Join(cgRoot, "plain-not-cgroup")
		if err := os.MkdirAll(plainDir, 0700); err != nil {
			t.Fatal(err)
		}
		ops := systemdOps{
			stop: func(context.Context, string) error { return nil },
			kill: func(context.Context, string) error { return nil },
			show: func(context.Context, string) (string, error) {
				return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nControlGroup=\nMainPID=0\n", nil
			},
			verifyCgroupV2:    func() error { return nil },
			cgroupRoot:        cgRoot,
			userCgroupSubtree: func(context.Context) (string, error) { return plainDir, nil },
		}
		if err := stopUnitWithOps(context.Background(), unit, ops); err == nil {
			t.Fatal("StopUnit returned nil when user subtree lacked cgroup.controllers")
		}
	})

	t.Run("omitted_main_pid", func(t *testing.T) {
		ops := systemdOps{
			stop: func(context.Context, string) error { return nil },
			kill: func(context.Context, string) error { return nil },
			show: func(context.Context, string) (string, error) {
				return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nControlGroup=\n", nil
			},
			verifyCgroupV2:    func() error { return nil },
			cgroupRoot:        cgRoot,
			userCgroupSubtree: func(context.Context) (string, error) { return userTree, nil },
		}
		if err := stopUnitWithOps(context.Background(), unit, ops); err == nil {
			t.Fatal("StopUnit returned nil on omitted MainPID")
		}
	})

	t.Run("existing_unit_dir_missing_events_and_procs", func(t *testing.T) {
		ambigRoot := t.TempDir()
		ambigUserTree := makeFakeUserCgroupSubtree(t, ambigRoot)
		unitCG := filepath.Join(ambigUserTree, "app.slice", unit)
		if err := os.MkdirAll(unitCG, 0700); err != nil {
			t.Fatal(err)
		}
		ops := systemdOps{
			stop: func(context.Context, string) error { return nil },
			kill: func(context.Context, string) error { return nil },
			show: func(context.Context, string) (string, error) {
				return "LoadState=loaded\nActiveState=inactive\nSubState=dead\nControlGroup=\nMainPID=0\n", nil
			},
			verifyCgroupV2:    func() error { return nil },
			cgroupRoot:        ambigRoot,
			userCgroupSubtree: func(context.Context) (string, error) { return ambigUserTree, nil },
		}
		if err := stopUnitWithOps(context.Background(), unit, ops); err == nil {
			t.Fatal("StopUnit returned nil when matching unit cgroup directory existed without cgroup.events or cgroup.procs")
		}
	})
}

func TestStopUnitReturnsNilWhenNotFoundAndVerifiedCgroupEmpty(t *testing.T) {
	unit := "nectere-lease-0123456789abcdef0123456789abcdef.service"
	cgRoot := t.TempDir()
	userTree := makeFakeUserCgroupSubtree(t, cgRoot)
	ops := systemdOps{
		stop: func(context.Context, string) error { return nil },
		kill: func(context.Context, string) error { return nil },
		show: func(context.Context, string) (string, error) {
			return "LoadState=not-found\nActiveState=inactive\nSubState=dead\nControlGroup=\nMainPID=0\n", nil
		},
		verifyCgroupV2:    func() error { return nil },
		cgroupRoot:        cgRoot,
		userCgroupSubtree: func(context.Context) (string, error) { return userTree, nil },
		pollInterval:      5 * time.Millisecond,
	}
	if err := stopUnitWithOps(context.Background(), unit, ops); err != nil {
		t.Fatalf("expected nil for conclusively absent unit, got %v", err)
	}
}

func TestProbeValidatesExactLimitsAndMounts(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("probe requires non-root")
	}
	spec := testProfile(t)
	spec.WriteDirs = []string{"out"}
	if err := os.Mkdir(filepath.Join(spec.Workspace, "out"), 0700); err != nil {
		t.Fatal(err)
	}

	orig := runProbeFn
	t.Cleanup(func() { runProbeFn = orig })

	var gotSpec Spec
	runProbeFn = func(_ context.Context, s Spec, _ string, _ time.Time) (string, error) {
		gotSpec = s
		return strings.Join([]string{
			"100 99 0:42 / / ro,nosuid,nodev - tmpfs tmpfs rw",
			"101 100 8:1 /usr/bin /usr/bin ro - ext4 /dev/sda1 rw",
			"102 100 0:43 / /proc rw - proc proc rw",
			"103 100 0:45 / /tmp rw - tmpfs tmpfs rw",
			"104 100 8:1 /ws /workspace ro - ext4 /dev/sda1 rw",
			"105 104 8:1 /ws/out /workspace/out rw - ext4 /dev/sda1 rw",
		}, "\n"), nil
	}

	if err := Probe(context.Background(), spec); err != nil {
		t.Fatalf("Probe failed on valid mountinfo: %v", err)
	}
	if gotSpec.MemoryBytes != spec.MemoryBytes || gotSpec.CPUPercent != spec.CPUPercent || gotSpec.Workspace != spec.Workspace {
		t.Fatalf("Probe did not preserve exact spec limits: got %+v want %+v", gotSpec, spec)
	}
	if len(gotSpec.Command) != 2 || gotSpec.Command[1] != "/proc/self/mountinfo" {
		t.Fatalf("Probe did not execute harmless mountinfo command: %v", gotSpec.Command)
	}

	// Missing rw writeDir mount must fail closed.
	runProbeFn = func(_ context.Context, _ Spec, _ string, _ time.Time) (string, error) {
		return strings.Join([]string{
			"100 99 0:42 / / ro - tmpfs tmpfs rw",
			"102 100 0:43 / /proc rw - proc proc rw",
			"103 100 0:45 / /tmp rw - tmpfs tmpfs rw",
			"104 100 8:1 /ws /workspace ro - ext4 /dev/sda1 rw",
		}, "\n"), nil
	}
	if err := Probe(context.Background(), spec); err == nil {
		t.Fatal("Probe accepted missing write grant mount")
	}
}
