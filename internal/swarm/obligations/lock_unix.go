//go:build darwin || linux

package obligations

import (
	"errors"
	"os"
	"syscall"
)

func lock(dir string) (func(), error) {
	f, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, errors.New("cannot exclusively lock obligation frontier")
	}
	return func() { f.Close() }, nil
}
