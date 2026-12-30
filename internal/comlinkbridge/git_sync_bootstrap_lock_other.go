//go:build !unix

package comlinkbridge

import (
	"context"
	"errors"
	"os"
)

var errBootstrapLockUnsupported = errors.New("comlinkbridge: cold repo bootstrap requires supported exclusive file locking")

func lockRepoBootstrapFile(context.Context, string) (*os.File, error) {
	return nil, errBootstrapLockUnsupported
}

func tryLockRepoBootstrapFile(string) (*os.File, bool, error) {
	return nil, false, errBootstrapLockUnsupported
}

func unlockRepoBootstrapFile(*os.File) {}
