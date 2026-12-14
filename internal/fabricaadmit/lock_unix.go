//go:build unix

package fabricaadmit

import (
	"os"

	"golang.org/x/sys/unix"
)

func lockAdmitFile(f *os.File) error   { return unix.Flock(int(f.Fd()), unix.LOCK_EX) }
func unlockAdmitFile(f *os.File) error { return unix.Flock(int(f.Fd()), unix.LOCK_UN) }
