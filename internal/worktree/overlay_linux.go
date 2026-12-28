//go:build linux

package worktree

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func detectOverlayTools() (fuseBin, unmountBin, reason string) {
	if envFuse := strings.TrimSpace(os.Getenv(EnvFuseOverlayFSBin)); envFuse != "" {
		if st, err := os.Stat(envFuse); err != nil || st.IsDir() {
			return "", "", fmt.Sprintf("custom %s %q not found", EnvFuseOverlayFSBin, envFuse)
		}
		fuseBin = envFuse
	} else {
		p, err := exec.LookPath("fuse-overlayfs")
		if err != nil {
			return "", "", "fuse-overlayfs binary not found in PATH"
		}
		fuseBin = p
	}

	if envUm := strings.TrimSpace(os.Getenv(EnvFusermountBin)); envUm != "" {
		if st, err := os.Stat(envUm); err != nil || st.IsDir() {
			return "", "", fmt.Sprintf("custom %s %q not found", EnvFusermountBin, envUm)
		}
		unmountBin = envUm
	} else if p, err := exec.LookPath("fusermount3"); err == nil {
		unmountBin = p
	} else if p, err := exec.LookPath("fusermount"); err == nil {
		unmountBin = p
	} else {
		return "", "", "fusermount3/fusermount binary not found in PATH"
	}

	f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0)
	if err != nil {
		return "", "", fmt.Sprintf("/dev/fuse unavailable: %v", err)
	}
	_ = f.Close()
	return fuseBin, unmountBin, ""
}

func probeOverlayLive(ctx context.Context) OverlayProbeResult {
	fuseBin, unmountBin, reason := detectOverlayTools()
	if reason != "" {
		return OverlayProbeResult{Supported: false, Reason: reason}
	}

	tmpRoot, err := os.MkdirTemp("", "nectere-fuse-probe-*")
	if err != nil {
		return OverlayProbeResult{Supported: false, Reason: fmt.Sprintf("mkdirtemp: %v", err)}
	}
	defer func() {
		makeTreeWritable(tmpRoot)
		_ = os.RemoveAll(tmpRoot)
	}()

	lowerDir := filepath.Join(tmpRoot, "lower")
	upperDir := filepath.Join(tmpRoot, "upper")
	workDir := filepath.Join(tmpRoot, "work")
	mergedDir := filepath.Join(tmpRoot, "merged")
	for _, d := range []string{lowerDir, upperDir, workDir, mergedDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return OverlayProbeResult{Supported: false, Reason: fmt.Sprintf("mkdir probe dir: %v", err)}
		}
	}
	if err := os.MkdirAll(filepath.Join(lowerDir, "sub"), 0o755); err != nil {
		return OverlayProbeResult{Supported: false, Reason: fmt.Sprintf("mkdir lower subdir: %v", err)}
	}
	if err := os.WriteFile(filepath.Join(lowerDir, "sub", "base.txt"), []byte("ro-base\n"), 0o644); err != nil {
		return OverlayProbeResult{Supported: false, Reason: fmt.Sprintf("write lower sentinel: %v", err)}
	}

	if err := mountOverlayWithBin(ctx, fuseBin, OverlayMountSpec{
		LowerDir:  lowerDir,
		UpperDir:  upperDir,
		WorkDir:   workDir,
		MergedDir: mergedDir,
	}); err != nil {
		return OverlayProbeResult{Supported: false, FuseOverlayFSPath: fuseBin, FusermountPath: unmountBin, Reason: fmt.Sprintf("live mount failed: %v", err)}
	}
	defer func() {
		umCtx, cancel := context.WithTimeout(context.Background(), defaultOverlayUnmountTimeout)
		_ = unmountOverlayWithBin(umCtx, unmountBin, mergedDir)
		cancel()
	}()

	got, err := os.ReadFile(filepath.Join(mergedDir, "sub", "base.txt"))
	if err != nil || string(got) != "ro-base\n" {
		return OverlayProbeResult{Supported: false, FuseOverlayFSPath: fuseBin, FusermountPath: unmountBin, Reason: fmt.Sprintf("read through overlay failed: %v", err)}
	}
	// Verify CoW copy-up on modifying an existing lowerdir file inside a subdir.
	if err := os.WriteFile(filepath.Join(mergedDir, "sub", "base.txt"), []byte("cow-modified\n"), 0o644); err != nil {
		return OverlayProbeResult{Supported: false, FuseOverlayFSPath: fuseBin, FusermountPath: unmountBin, Reason: fmt.Sprintf("CoW modify failed: %v", err)}
	}
	if orig, err := os.ReadFile(filepath.Join(lowerDir, "sub", "base.txt")); err != nil || string(orig) != "ro-base\n" {
		return OverlayProbeResult{Supported: false, FuseOverlayFSPath: fuseBin, FusermountPath: unmountBin, Reason: "CoW modify mutated lowerdir"}
	}
	if err := os.WriteFile(filepath.Join(mergedDir, "sub", "cow.txt"), []byte("upper-write\n"), 0o600); err != nil {
		return OverlayProbeResult{Supported: false, FuseOverlayFSPath: fuseBin, FusermountPath: unmountBin, Reason: fmt.Sprintf("CoW write failed: %v", err)}
	}
	if _, err := os.Stat(filepath.Join(upperDir, "sub", "cow.txt")); err != nil {
		return OverlayProbeResult{Supported: false, FuseOverlayFSPath: fuseBin, FusermountPath: unmountBin, Reason: "CoW write did not land in upperdir"}
	}
	if _, err := os.Stat(filepath.Join(lowerDir, "sub", "cow.txt")); err == nil {
		return OverlayProbeResult{Supported: false, FuseOverlayFSPath: fuseBin, FusermountPath: unmountBin, Reason: "CoW write leaked into lowerdir"}
	}
	if err := unmountOverlayWithBin(ctx, unmountBin, mergedDir); err != nil {
		return OverlayProbeResult{Supported: false, FuseOverlayFSPath: fuseBin, FusermountPath: unmountBin, Reason: fmt.Sprintf("unmount failed: %v", err)}
	}
	return OverlayProbeResult{
		Supported:         true,
		FuseOverlayFSPath: fuseBin,
		FusermountPath:    unmountBin,
	}
}

// MountOverlay mounts a detached owner-only fuse-overlayfs instance at spec.MergedDir.
func MountOverlay(ctx context.Context, spec OverlayMountSpec) error {
	fuseBin, _, reason := detectOverlayTools()
	if reason != "" {
		return fmt.Errorf("%w: %s", ErrOverlayUnsupported, reason)
	}
	return mountOverlayWithBin(ctx, fuseBin, spec)
}

func mountOverlayWithBin(ctx context.Context, fuseBin string, spec OverlayMountSpec) error {
	lowerDir, err := validateOverlayOptionPath(spec.LowerDir)
	if err != nil {
		return fmt.Errorf("lowerdir: %w", err)
	}
	upperDir, err := validateOverlayOptionPath(spec.UpperDir)
	if err != nil {
		return fmt.Errorf("upperdir: %w", err)
	}
	workDir, err := validateOverlayOptionPath(spec.WorkDir)
	if err != nil {
		return fmt.Errorf("workdir: %w", err)
	}
	mergedDir, err := validateOverlayOptionPath(spec.MergedDir)
	if err != nil {
		return fmt.Errorf("mergeddir: %w", err)
	}

	// Strict owner-only mount (NEVER pass allow_other). fuse-overlayfs daemonizes after
	// completing kernel mount setup, so Run() returns only once mergedDir is live and leaves
	// zero lingering pipes or child-wait goroutines.
	opts := fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s,noatime", lowerDir, upperDir, workDir)
	cmd := exec.CommandContext(ctx, fuseBin, "-o", opts, mergedDir)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("fuse-overlayfs mount %s: %w (%s)", mergedDir, err, strings.TrimSpace(stderr.String()))
	}
	if !isOverlayMounted(mergedDir) {
		return fmt.Errorf("fuse-overlayfs exited 0 but %s is not listed in /proc/self/mountinfo", mergedDir)
	}
	return nil
}

// UnmountOverlay cleanly unmounts mergedDir via fusermount3 -u, escalating to lazy unmount
// (-u -z) on EBUSY, and waits briefly until /proc/self/mountinfo confirms unmount completion.
func UnmountOverlay(ctx context.Context, mergedDir string) error {
	trimmed := strings.TrimSpace(mergedDir)
	if trimmed == "" {
		return nil
	}
	absMerged, err := filepath.Abs(trimmed)
	if err != nil {
		return err
	}
	absMerged = filepath.Clean(absMerged)
	if !isOverlayMounted(absMerged) {
		return nil
	}
	_, unmountBin, reason := detectOverlayTools()
	if reason != "" {
		// Still try standard fusermount3/fusermount paths even if fuse-overlayfs is absent.
		if p, err := exec.LookPath("fusermount3"); err == nil {
			unmountBin = p
		} else if p, err := exec.LookPath("fusermount"); err == nil {
			unmountBin = p
		} else {
			return fmt.Errorf("%w: %s", ErrOverlayUnsupported, reason)
		}
	}
	return unmountOverlayWithBin(ctx, unmountBin, absMerged)
}

func unmountOverlayWithBin(ctx context.Context, unmountBin, mergedDir string) error {
	absMerged, err := filepath.Abs(strings.TrimSpace(mergedDir))
	if err != nil {
		return err
	}
	absMerged = filepath.Clean(absMerged)
	if !isOverlayMounted(absMerged) {
		return nil
	}

	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, unmountBin, "-u", "--", absMerged)
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		// Escalate to lazy unmount (-z) on EBUSY / ENOTCONN so lingering fds never block teardown.
		stderr.Reset()
		lazyCmd := exec.CommandContext(ctx, unmountBin, "-u", "-z", "--", absMerged)
		lazyCmd.Stderr = &stderr
		if lErr := lazyCmd.Run(); lErr != nil {
			if !isOverlayMounted(absMerged) {
				return nil
			}
			return fmt.Errorf("fusermount lazy unmount %s failed: %w (%s)", absMerged, lErr, strings.TrimSpace(stderr.String()))
		}
	}

	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if !isOverlayMounted(absMerged) {
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(20 * time.Millisecond):
		}
	}
	return nil
}

func isOverlayMounted(mergedDir string) bool {
	target := filepath.Clean(mergedDir)
	raw, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false
	}
	for _, m := range parseMountInfoOverlays(string(raw), nil) {
		if filepath.Clean(m.MountPoint) == target {
			return true
		}
	}
	return false
}

// ListMountedOverlays returns all active fuse.fuse-overlayfs mounts under managedRoots
// (or all fuse.fuse-overlayfs mounts if managedRoots is empty).
func ListMountedOverlays(managedRoots []string) ([]MountedOverlay, error) {
	raw, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	return parseMountInfoOverlays(string(raw), managedRoots), nil
}

func unescapeMountInfoPath(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if v, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func parseMountInfoOverlays(raw string, managedRoots []string) []MountedOverlay {
	normRoots := make([]string, 0, len(managedRoots))
	for _, r := range managedRoots {
		tr := strings.TrimSpace(r)
		if tr == "" {
			continue
		}
		if abs, err := filepath.Abs(tr); err == nil {
			tr = abs
		}
		normRoots = append(normRoots, filepath.Clean(tr))
	}

	var out []MountedOverlay
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		sepIdx := strings.Index(line, " - ")
		if sepIdx < 0 {
			continue
		}
		leftFields := strings.Fields(line[:sepIdx])
		rightFields := strings.Fields(line[sepIdx+3:])
		if len(leftFields) < 5 || len(rightFields) < 1 {
			continue
		}
		fsType := rightFields[0]
		if fsType != "fuse.fuse-overlayfs" && fsType != "fuse.overlayfs" {
			continue
		}
		mp := filepath.Clean(unescapeMountInfoPath(leftFields[4]))
		if len(normRoots) > 0 {
			matched := false
			for _, root := range normRoots {
				if mp == root || strings.HasPrefix(mp, root+string(os.PathSeparator)) {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		out = append(out, MountedOverlay{MountPoint: mp, FSType: fsType})
	}
	return out
}

// SweepOrphanOverlays finds fuse-overlayfs mounts under managedRoots that are not in
// keepMergedDirs (including dead/ENOTCONN mounts from crashed processes), unmounts them
// cleanly (with lazy escalation), and deletes their orphaned slot directories.
func SweepOrphanOverlays(ctx context.Context, managedRoots []string, keepMergedDirs map[string]bool) (*OverlaySweepResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	res := &OverlaySweepResult{}
	if len(managedRoots) == 0 {
		return res, nil
	}
	mounts, err := ListMountedOverlays(managedRoots)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return res, nil
		}
		return res, err
	}
	keepNorm := make(map[string]bool, len(keepMergedDirs))
	for p, keep := range keepMergedDirs {
		if keep && strings.TrimSpace(p) != "" {
			if abs, aErr := filepath.Abs(p); aErr == nil {
				keepNorm[filepath.Clean(abs)] = true
			} else {
				keepNorm[filepath.Clean(p)] = true
			}
		}
	}

	for _, m := range mounts {
		mp := filepath.Clean(m.MountPoint)
		if keepNorm[mp] {
			res.SkippedActive = append(res.SkippedActive, mp)
			continue
		}
		umCtx, cancel := context.WithTimeout(ctx, defaultOverlayUnmountTimeout)
		uErr := UnmountOverlay(umCtx, mp)
		cancel()
		if uErr != nil {
			res.Errors = append(res.Errors, fmt.Sprintf("unmount %s: %v", mp, uErr))
			continue
		}
		res.Unmounted = append(res.Unmounted, mp)

		if filepath.Base(mp) == "merged" {
			slotDir := filepath.Dir(mp)
			if _, ok := ReadOverlaySidecar(slotDir); ok || pathExists(filepath.Join(slotDir, "upper")) {
				makeTreeWritable(slotDir)
				if rmErr := os.RemoveAll(slotDir); rmErr != nil {
					res.Errors = append(res.Errors, fmt.Sprintf("remove slot %s: %v", slotDir, rmErr))
				} else {
					res.RemovedSlots = append(res.RemovedSlots, slotDir)
					_ = os.Remove(filepath.Dir(slotDir))
				}
			}
		}
	}
	return res, nil
}
