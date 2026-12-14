//go:build !linux

package leaseworker

import (
	"context"
	"errors"
	"time"
)

var errLinuxOnly = errors.New("lease workers require Linux with systemd, cgroup v2 and bubblewrap")

func Run(context.Context, Spec, string, time.Time) (string, error) {
	return "", errLinuxOnly
}

func RunUnit(context.Context, string, Spec, string, time.Time) (string, error) {
	return "", errLinuxOnly
}

func Probe(context.Context, Spec) error {
	return errLinuxOnly
}

func StopUnit(context.Context, string) error {
	return errLinuxOnly
}

func RunWithGrant(context.Context, Spec, string, time.Time, RuntimeGrant) (string, error) {
	return "", errLinuxOnly
}

func UnitActive(context.Context, string) (bool, bool) {
	return false, false
}
