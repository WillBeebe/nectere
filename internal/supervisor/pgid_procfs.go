//go:build !darwin

package supervisor

import "os"

// systemPGIDMinStartUnix inspects /proc/<pid>/stat on Linux to estimate the oldest
// start timestamp (Unix seconds) among live processes belonging to pgid.
func systemPGIDMinStartUnix(pgid int) (int64, bool) {
	btime, ok := readProcBootTimeUnix()
	if !ok {
		return 0, false
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0, false
	}
	var minStart int64
	found := false
	for _, ent := range entries {
		name := ent.Name()
		if !ent.IsDir() || !isASCIIAllDigits(name) {
			continue
		}
		pidPGID, startTicks, ok := readProcStatPGIDAndStart("/proc/" + name + "/stat")
		if !ok || pidPGID != pgid {
			continue
		}
		// Linux /proc/<pid>/stat starttime is always reported in USER_HZ (100 ticks/sec).
		startUnix := btime + int64(startTicks/100)
		if !found || startUnix < minStart {
			minStart = startUnix
			found = true
		}
	}
	return minStart, found
}
