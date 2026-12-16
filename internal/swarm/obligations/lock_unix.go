//go:build darwin || linux

package obligations

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func lock(dir string) (func(), error) {
	f, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		f.Close()
		return nil, errors.New("cannot exclusively lock obligation frontier")
	}
	return func() { f.Close() }, nil
}
