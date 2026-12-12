package flatfile

import (
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
)

var temporarySequence atomic.Uint64

// WriteFileAtomic preserves the legacy same-directory rename behavior and 0600 mode.
func WriteFileAtomic(target string, content []byte, ensureDir bool) error {
	if ensureDir {
		if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
			return err
		}
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", target, os.Getpid(), temporarySequence.Add(1))
	err := os.WriteFile(tmp, content, 0o600)
	if err == nil {
		err = os.Rename(tmp, target)
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}
