//go:build windows

package main

import (
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/WillBeebe/eventum/contract"
	"golang.org/x/sys/windows"
)

func ensureSingleHardlink(path string) error {
	pathPtr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	h, err := windows.CreateFile(
		pathPtr,
		0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		return err
	}
	defer func() { _ = windows.CloseHandle(h) }()
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		return err
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 || info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		return fmt.Errorf("refusing symlink or directory path %q", path)
	}
	if info.NumberOfLinks > 1 {
		return fmt.Errorf("refusing hardlink-aliased path %q (%d links)", path, info.NumberOfLinks)
	}
	return nil
}

// tryAcquireReviewScopeLock opens a fresh file handle and acquires a
// non-blocking exclusive LockFileEx byte-range lock. On Windows LockFileEx is
// scoped per file handle, serializing both sibling instances in one process and
// distinct OS processes.
func tryAcquireReviewScopeLock(lockDir, lockPath string) (reviewScopeLock, error) {
	if err := ensureReviewLockDir(lockDir); err != nil {
		return nil, err
	}
	pathPtr, err := windows.UTF16PtrFromString(lockPath)
	if err != nil {
		return nil, contract.WrapError(contract.ErrKindInvalid, contract.ReasonInvalidID,
			fmt.Sprintf("encode review scheduler lock path %q", lockPath), err)
	}
	h, err := windows.CreateFile(
		pathPtr,
		windows.GENERIC_READ|windows.GENERIC_WRITE,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_ALWAYS,
		windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		return nil, contract.WrapError(contract.ErrKindPermanent, contract.ReasonCorruptState,
			fmt.Sprintf("open review scheduler lock %q", lockPath), err)
	}
	f := os.NewFile(uintptr(h), lockPath)
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info); err != nil {
		_ = f.Close()
		return nil, contract.WrapError(contract.ErrKindPermanent, contract.ReasonCorruptState,
			fmt.Sprintf("inspect review scheduler lock %q", lockPath), err)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 || info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		_ = f.Close()
		return nil, contract.NewError(contract.ErrKindInvalid, contract.ReasonInvalidID,
			fmt.Sprintf("review scheduler lock %q is not a regular file", lockPath))
	}
	if info.NumberOfLinks > 1 {
		_ = f.Close()
		return nil, contract.NewError(contract.ErrKindInvalid, contract.ReasonInvalidID,
			fmt.Sprintf("refusing hardlink-aliased review scheduler lock %q (%d links)", lockPath, info.NumberOfLinks))
	}
	var ol windows.Overlapped
	err = windows.LockFileEx(
		windows.Handle(f.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0,
		1,
		0,
		&ol,
	)
	if err != nil {
		_ = f.Close()
		if errors.Is(err, windows.ERROR_LOCK_VIOLATION) || errors.Is(err, windows.ERROR_IO_PENDING) {
			return nil, contract.NewError(contract.ErrKindConflict, contract.ReasonLockHeld,
				fmt.Sprintf("review scheduler lock %q is already held by another owner", lockPath))
		}
		return nil, contract.WrapError(contract.ErrKindPermanent, contract.ReasonCorruptState,
			fmt.Sprintf("LockFileEx review scheduler lock %q", lockPath), err)
	}
	return &osReviewScopeLock{file: f}, nil
}

type osReviewScopeLock struct {
	mu       sync.Mutex
	file     *os.File
	released bool
}

// Release unlocks and closes the file handle without unlinking the lock file.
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

	var ol windows.Overlapped
	unlockErr := windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &ol)
	closeErr := f.Close()
	if unlockErr != nil {
		return unlockErr
	}
	return closeErr
}
