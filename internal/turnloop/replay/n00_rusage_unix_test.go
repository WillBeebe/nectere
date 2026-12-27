//go:build unix && !aix && !illumos && !solaris

package replay

import "syscall"

func captureRusage() (userUs, sysUs int64, ok bool) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, 0, false
	}
	return int64(ru.Utime.Sec)*1_000_000 + int64(ru.Utime.Usec),
		int64(ru.Stime.Sec)*1_000_000 + int64(ru.Stime.Usec),
		true
}
