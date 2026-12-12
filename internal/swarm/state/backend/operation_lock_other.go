//go:build !unix

package backend

import (
	"errors"
	"os"
)

func lockOperationJournal(*os.File) error {
	return errors.New("operation journal requires supported exclusive file locking")
}
func unlockOperationJournal(*os.File) error { return nil }
