//go:build !linux

package leaseworker

import (
	"context"
	"errors"
	"time"
)

func Run(context.Context, Spec, string, time.Time) (string, error) {
	return "", errors.New("lease workers require Linux with systemd, cgroup v2 and bubblewrap")
}
