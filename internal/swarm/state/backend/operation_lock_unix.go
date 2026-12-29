//go:build darwin || linux

package backend

import (
	"os"
	"syscall"
)

func lockOperationJournal(file *os.File) error {
	return syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}
func unlockOperationJournal(file *os.File) error {
	return syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
}
