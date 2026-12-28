//go:build windows

package runtime

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"unsafe"
)

const (
	nativeOSLeaseSupported     = true
	winLockfileExclusive       = 0x00000002
	winLockfileFailImmediately = 0x00000001
	winErrLockViolation        = syscall.Errno(33)
)

var (
	modKernel32      = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = modKernel32.NewProc("LockFileEx")
	procUnlockFileEx = modKernel32.NewProc("UnlockFileEx")
)

func flockExclusiveNonBlocking(f *os.File) error {
	var ol syscall.Overlapped
	r1, _, e1 := procLockFileEx.Call(
		f.Fd(),
		uintptr(winLockfileExclusive|winLockfileFailImmediately),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&ol)),
	)
	if r1 != 0 {
		return nil
	}
	if e1 == winErrLockViolation || e1 == syscall.ERROR_IO_PENDING {
		return ErrSenderActive
	}
	return e1
}

func flockUnlock(f *os.File) {
	if f == nil {
		return
	}
	var ol syscall.Overlapped
	_, _, _ = procUnlockFileEx.Call(
		f.Fd(),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&ol)),
	)
}

// canonicalizeDBIdentity resolves symlinks on Windows to a single canonical path
// and fails closed on multi-hardlink aliases (NumberOfLinks > 1) via
// GetFileInformationByHandle so two SQLite connections cannot split lock
// namespaces or WAL sidecars.
func canonicalizeDBIdentity(absPath string) (string, error) {
	resolved, err := filepath.EvalSymlinks(absPath)
	if err != nil {
		return "", wrapStorageErr("resolve canonical db path", err)
	}
	pathPtr, err := syscall.UTF16PtrFromString(resolved)
	if err != nil {
		return "", wrapStorageErr("utf16 canonical db path", err)
	}
	h, err := syscall.CreateFile(
		pathPtr,
		0,
		syscall.FILE_SHARE_READ|syscall.FILE_SHARE_WRITE|syscall.FILE_SHARE_DELETE,
		nil,
		syscall.OPEN_EXISTING,
		syscall.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		return "", wrapStorageErr("open handle for canonical db identity", err)
	}
	defer syscall.CloseHandle(h)
	var info syscall.ByHandleFileInformation
	if err := syscall.GetFileInformationByHandle(h, &info); err != nil {
		return "", wrapStorageErr("stat canonical db handle", err)
	}
	if info.NumberOfLinks > 1 {
		return "", fmt.Errorf("%w: hardlink-aliased db_path (%d links) is unsupported for exclusive dispatch lease namespace", ErrInvalidConfig, info.NumberOfLinks)
	}
	return resolved, nil
}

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
