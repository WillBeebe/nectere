//go:build windows

package activeconv

import (
	"errors"
	"os"
	"syscall"
)

var errSymlinkPath = errors.New("path is a symlink")

const (
	winProcessQueryLimitedInfo = 0x1000
	winStillActive             = 259
)

func openFileNoFollow(path string, flag int, perm os.FileMode) (*os.File, error) {
	if info, err := os.Lstat(path); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return nil, errSymlinkPath
	}
	return os.OpenFile(path, flag, perm)
}

func isSymlinkOpenErr(err error) bool {
	return errors.Is(err, errSymlinkPath)
}

func openReadOnlyNonBlocking(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDONLY, 0)
}

func isPIDAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	h, err := syscall.OpenProcess(winProcessQueryLimitedInfo, false, uint32(pid))
	if err != nil {
		h, err = syscall.OpenProcess(syscall.PROCESS_QUERY_INFORMATION, false, uint32(pid))
		if err != nil {
			return false
		}
	}
	defer syscall.CloseHandle(h)
	var code uint32
	if err := syscall.GetExitCodeProcess(h, &code); err != nil {
		return false
	}
	return code == winStillActive
}
