//go:build windows

package main

import (
	"errors"
	"os"
)

var errSymlinkPath = errors.New("path is a symlink")

func openReadOnlyNoFollow(path string) (*os.File, error) {
	if info, err := os.Lstat(path); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return nil, errSymlinkPath
	}
	return os.OpenFile(path, os.O_RDONLY, 0)
}
