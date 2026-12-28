//go:build !unix && !windows

package runtime

import (
	"fmt"
	"os"
	"path/filepath"
)

const nativeOSLeaseSupported = false

func flockExclusiveNonBlocking(_ *os.File) error {
	return fmt.Errorf("%w: native OS advisory dispatch leases require unix or windows", ErrStorageFailure)
}

func flockUnlock(_ *os.File) {}

// On platforms without native OS file locking, canonicalize symlinks cleanly
// for legacy opens while leaving nativeOSLeaseSupported = false so candidate
// ownership operations fail closed instead of falling back silently.
func canonicalizeDBIdentity(absPath string) (string, error) {
	if resolved, err := filepath.EvalSymlinks(absPath); err == nil {
		return resolved, nil
	}
	return absPath, nil
}

func resolvePreOpenDBPath(absPath string) (string, error) {
	if resolved, err := filepath.EvalSymlinks(absPath); err == nil {
		return resolved, nil
	}
	if resolvedDir, err := filepath.EvalSymlinks(filepath.Dir(absPath)); err == nil {
		return filepath.Join(resolvedDir, filepath.Base(absPath)), nil
	}
	return absPath, nil
}
