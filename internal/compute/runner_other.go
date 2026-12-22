//go:build !linux && !darwin

package compute

import (
	"errors"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

func newIsolatedRunner(leaseworker.Spec, string) (Runner, error) {
	return nil, errors.New("linux-isolated runner requires Linux with systemd, cgroup v2 and bubblewrap")
}

func newCooperativeRunner(leaseworker.Spec, string) (Runner, error) {
	return nil, errors.New("cooperative runner requires macOS or Linux")
}
