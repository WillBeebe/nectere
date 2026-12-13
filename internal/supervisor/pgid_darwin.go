package supervisor

import "golang.org/x/sys/unix"

// Include surviving children even if the group leader has exited.
func systemPGIDMinStartUnix(pgid int) (int64, bool) {
	procs, err := unix.SysctlKinfoProcSlice("kern.proc.pgrp", pgid)
	if err != nil {
		return 0, false
	}
	var oldest int64
	for _, proc := range procs {
		start := proc.Proc.P_starttime.Sec
		if int(proc.Eproc.Pgid) == pgid && start > 0 && (oldest == 0 || start < oldest) {
			oldest = start
		}
	}
	return oldest, oldest != 0
}
