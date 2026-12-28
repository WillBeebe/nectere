//go:build unix

package main

import (
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/WillBeebe/eventum/contract"
	"golang.org/x/sys/unix"
)

func retryUnixEINTR(fn func() error) error {
	for {
		err := fn()
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

func ensureSingleHardlink(path string) error {
	var st unix.Stat_t
	if err := retryUnixEINTR(func() error { return unix.Stat(path, &st) }); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("path %q is not a regular file", path)
	}
	if st.Nlink > 1 {
		return fmt.Errorf("refusing hardlink-aliased path %q (%d links)", path, st.Nlink)
	}
	return nil
}

// tryAcquireReviewScopeLock opens a fresh file description with O_NOFOLLOW and
// takes a non-blocking exclusive flock(LOCK_EX|LOCK_NB). Because BSD flock is
// bound to the open file description (not PID), separate handles in the same
// process and across distinct OS processes mutually exclude each other.
func tryAcquireReviewScopeLock(lockDir, lockPath string) (reviewScopeLock, error) {
	if err := ensureReviewLockDir(lockDir); err != nil {
		return nil, err
	}
	var fd int
	err := retryUnixEINTR(func() error {
		var openErr error
		fd, openErr = unix.Open(lockPath, unix.O_RDWR|unix.O_CREAT|unix.O_CLOEXEC|unix.O_NONBLOCK|unix.O_NOFOLLOW, 0o600)
		return openErr
	})
	if err != nil {
		if errors.Is(err, unix.ELOOP) {
			return nil, contract.NewError(contract.ErrKindInvalid, contract.ReasonInvalidID,
				fmt.Sprintf("refusing symlink review scheduler lock file %q", lockPath))
		}
		return nil, contract.WrapError(contract.ErrKindPermanent, contract.ReasonCorruptState,
			fmt.Sprintf("open review scheduler lock %q", lockPath), err)
	}

	f := os.NewFile(uintptr(fd), lockPath)
	var st unix.Stat_t
	if statErr := retryUnixEINTR(func() error { return unix.Fstat(fd, &st) }); statErr != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
		_ = f.Close()
		return nil, contract.NewError(contract.ErrKindInvalid, contract.ReasonInvalidID,
			fmt.Sprintf("review scheduler lock %q is not a regular file", lockPath))
	}
	if st.Nlink > 1 {
		_ = f.Close()
		return nil, contract.NewError(contract.ErrKindInvalid, contract.ReasonInvalidID,
			fmt.Sprintf("refusing hardlink-aliased review scheduler lock %q (%d links)", lockPath, st.Nlink))
	}

	if err := retryUnixEINTR(func() error { return unix.Flock(fd, unix.LOCK_EX|unix.LOCK_NB) }); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return nil, contract.NewError(contract.ErrKindConflict, contract.ReasonLockHeld,
				fmt.Sprintf("review scheduler lock %q is already held by another owner", lockPath))
		}
		return nil, contract.WrapError(contract.ErrKindPermanent, contract.ReasonCorruptState,
			fmt.Sprintf("flock review scheduler lock %q", lockPath), err)
	}

	return &osReviewScopeLock{file: f}, nil
}

type osReviewScopeLock struct {
	mu       sync.Mutex
	file     *os.File
	released bool
}

// Release unlocks and closes the open file description without unlinking the
// lock file so concurrent openers never lock disjoint inodes. Safe and
// idempotent across concurrent calls.
func (l *osReviewScopeLock) Release() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	if l.released || l.file == nil {
		l.released = true
		l.mu.Unlock()
		return nil
	}
	l.released = true
	f := l.file
	l.file = nil
	l.mu.Unlock()

	fd := int(f.Fd())
	unlockErr := retryUnixEINTR(func() error { return unix.Flock(fd, unix.LOCK_UN) })
	closeErr := f.Close()
	if unlockErr != nil {
		return unlockErr
	}
	return closeErr
}
