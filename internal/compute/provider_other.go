//go:build !darwin

package compute

import (
	"errors"

	"github.com/WillBeebe/nectere/internal/leaseworker"
)

func singleProcessRunner(leaseworker.Spec, string) (Runner, error) {
	return nil, errors.New("cooperative provider requires macOS, use linux-isolated on Linux")
}
