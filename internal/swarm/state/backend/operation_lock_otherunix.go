//go:build unix && !linux && !darwin

package backend

import (
	"golang.org/x/sys/unix"
	"os"
)

func lockOperationJournal(file *os.File) error {
	return unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
}
func unlockOperationJournal(file *os.File) error { return unix.Flock(int(file.Fd()), unix.LOCK_UN) }
