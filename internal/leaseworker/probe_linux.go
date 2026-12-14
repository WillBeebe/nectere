//go:build linux

package leaseworker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"
)

const defaultProbeTimeout = 15 * time.Second

// runProbeFn allows unit tests to intercept the probe launch without live systemd.
var runProbeFn = Run

// Probe validates that the host's user systemd manager, cgroup v2 controllers,
// workspace locks/inspection, and bubblewrap mount namespace actually enforce
// the profile's exact resource limits and mount layout using a real harmless
// read-only command before advertising linux-isolated execution.
func Probe(ctx context.Context, spec Spec) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	if !sandboxCommandAllowed(spec.Command[0]) {
		return fmt.Errorf("profile command %q is outside sandbox runtime paths", spec.Command[0])
	}
	if os.Geteuid() == 0 {
		return errors.New("lease workers require an unprivileged service account")
	}
	catPath, err := probeCatBinary()
	if err != nil {
		return err
	}
	probeSpec := spec
	probeSpec.Command = []string{catPath, "/proc/self/mountinfo"}

	timeout := min(defaultProbeTimeout, time.Duration(spec.TimeoutSeconds)*time.Second)
	deadline := time.Now().Add(timeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	out, err := runProbeFn(ctx, probeSpec, probeSpec.Workspace, deadline)
	if err != nil {
		return fmt.Errorf("linux isolation probe failed: %w", err)
	}
	if err := verifySandboxMountInfo(out, spec.WriteDirs); err != nil {
		return fmt.Errorf("linux isolation mount check failed: %w", err)
	}
	return nil
}

func probeCatBinary() (string, error) {
	for _, candidate := range []string{"/usr/bin/cat", "/bin/cat"} {
		info, err := os.Stat(candidate)
		if err == nil && info.Mode().IsRegular() && info.Mode()&0111 != 0 {
			return candidate, nil
		}
	}
	return "", errors.New("cannot locate /usr/bin/cat or /bin/cat for sandbox mount probe")
}
