//go:build !unix

package commons

import (
	"fmt"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/contract"
)

type ownerLock struct {
	realPath string
}

func acquireSoleOwnerLock(string) (*ownerLock, error) {
	return nil, fmt.Errorf("%w: %w", contract.ErrOwnerUnavailable, fabrica.ErrPersistenceUnsupported)
}

func (l *ownerLock) verify() error {
	return fabrica.ErrPersistenceUnsupported
}

func (l *ownerLock) release() {}
