//go:build !unix

package comlinkbridge

import (
	"errors"
	"os"
)

func lockRemoteJournal(*os.File) error {
	return errors.New("federation journal requires supported exclusive file locking")
}
func unlockRemoteJournal(*os.File) error { return nil }
