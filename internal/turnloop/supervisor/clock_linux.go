//go:build linux

package supervisor

import "golang.org/x/sys/unix"

const linuxBootIDPath = "/proc/sys/kernel/random/boot_id"
const bootClockID = unix.CLOCK_BOOTTIME

func newPlatformHostClock() (*HostClock, error) {
	return NewHostClockFromSource(linuxBootIDPath, readBootElapsed, nil)
}
