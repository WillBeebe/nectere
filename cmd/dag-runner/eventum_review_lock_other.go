//go:build !unix && !windows

package main

import (
	"fmt"

	"github.com/WillBeebe/eventum/contract"
)

func ensureSingleHardlink(path string) error {
	return fmt.Errorf("cross-instance review scheduler lock identity check (%q) requires unix or windows", path)
}

// tryAcquireReviewScopeLock fails closed on platforms lacking native OS-level
// advisory per-handle file locking (Unix flock or Windows LockFileEx).
func tryAcquireReviewScopeLock(_, _ string) (reviewScopeLock, error) {
	return nil, contract.NewError(contract.ErrKindUnsupported, contract.ReasonCapabilityMissing,
		"cross-instance review scheduler lock requires unix or windows")
}
