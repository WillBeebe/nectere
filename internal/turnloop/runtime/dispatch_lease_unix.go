//go:build unix

package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

const nativeOSLeaseSupported = true

func flockExclusiveNonBlocking(f *os.File) error {
	err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		return nil
	}
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
		return ErrSenderActive
	}
	return err
}

func flockUnlock(f *os.File) {
	if f != nil {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	}
}

// canonicalizeDBIdentity resolves symlinks to a single canonical filesystem
// path for the OS flock namespace and fails closed on multi-hardlink aliases
// (Nlink > 1) so two SQLite connections to the same underlying DB file cannot
// accidentally use disjoint lock namespaces or split SQLite WAL sidecars.
func canonicalizeDBIdentity(absPath string) (string, error) {
	resolved, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return "", wrapStorageErr("resolve canonical db path", err)
	}
	fi, err := os.Stat(resolved)
	if err != nil {
		return "", wrapStorageErr("stat canonical db path", err)
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
		return "", fmt.Errorf("%w: hardlink-aliased db_path (%d links) is unsupported for exclusive dispatch lease namespace", ErrInvalidConfig, st.Nlink)
	}
	return resolved, nil
}

// resolvePreOpenDBPath canonicalizes an existing DB path (or its parent dir
// when the file does not exist yet) BEFORE sql.Open so symlinks share the same
// WAL sidecars and hardlink aliases fail closed with ErrInvalidConfig before
// SQLite touches the file.
func resolvePreOpenDBPath(absPath string) (string, error) {
	if _, err := os.Lstat(absPath); err == nil {
		return canonicalizeDBIdentity(absPath)
	} else if !os.IsNotExist(err) {
		return "", wrapStorageErr("lstat db path", err)
	}
	resolvedDir, err := filepath.EvalSymlinks(filepath.Dir(absPath))
	if err != nil {
		return "", wrapStorageErr("resolve canonical db dir", err)
	}
	return filepath.Join(resolvedDir, filepath.Base(absPath)), nil
}
