//go:build darwin || linux

package cogitamus

import (
	"os"

	"golang.org/x/sys/unix"
)

// Lock the stable directory inode, since every write replaces the file.
func lockLessonDir(dir string) (func(), error) {
	f, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX); err != nil {
		f.Close()
		return nil, err
	}
	return func() { f.Close() }, nil
}
