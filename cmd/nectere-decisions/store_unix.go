//go:build darwin || linux

package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nexum/v3/decision"
	"golang.org/x/sys/unix"
)

// A separate inode stays locked even as the replica is replaced. Kernel
// locks are released on process exit, including after an interrupted merge.
func lock(path string) (func(), error) {
	f, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, errors.New("cannot open replica lock")
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || unix.Flock(int(f.Fd()), unix.LOCK_EX) != nil {
		f.Close()
		return nil, errors.New("cannot lock replica")
	}
	return func() { f.Close() }, nil
}

// Sync the data before replacement and the directory after. A sync failure
// after rename may mean the change is visible. Replaying a batch is safe.
func save(path string, nodes []decision.Node) error {
	parent := filepath.Dir(path)
	dir, err := os.Open(parent)
	if err != nil {
		return err
	}
	defer dir.Close()
	f, err := os.CreateTemp(parent, ".decisions-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(nodes); err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	return dir.Sync()
}
