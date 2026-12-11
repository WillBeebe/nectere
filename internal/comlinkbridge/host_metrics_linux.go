//go:build linux

package comlinkbridge

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

func collectOSHostMetrics(
	opts HostMetricsOptions,
	prevCPU procStatCPUSample,
	prevIdlePct int,
	hasPrevIdle bool,
) (osHostMetrics, procStatCPUSample, int, bool) {
	out := osHostMetrics{
		CPUCores: runtime.NumCPU(),
	}
	if out.CPUCores < 1 {
		out.CPUCores = 1
	}

	procRoot := strings.TrimSpace(opts.ProcRoot)
	if procRoot == "" {
		procRoot = "/proc"
	}

	if raw, err := os.ReadFile(filepath.Join(procRoot, "loadavg")); err == nil {
		if loadMilli, pErr := parseProcLoadavg(string(raw)); pErr == nil {
			out.Load1mMilli = loadMilli
		}
	}

	if raw, err := os.ReadFile(filepath.Join(procRoot, "meminfo")); err == nil {
		if totalB, availB, swapUsedB, pErr := parseProcMeminfo(string(raw)); pErr == nil {
			out.MemTotalBytes = totalB
			out.MemAvailBytes = availB
			out.SwapUsedBytes = swapUsedB
		}
	}

	nextCPU := prevCPU
	nextIdlePct := prevIdlePct
	nextHasIdle := hasPrevIdle
	if raw, err := os.ReadFile(filepath.Join(procRoot, "stat")); err == nil {
		if sample, pErr := parseProcStatCPU(string(raw)); pErr == nil {
			if pct, ok := computeProcCPUIdlePct(prevCPU, sample, prevIdlePct, hasPrevIdle); ok {
				out.CPUIdlePct = pct
				nextIdlePct = pct
				nextHasIdle = true
			}
			nextCPU = sample
		}
	}

	if raw, err := os.ReadFile(filepath.Join(procRoot, "pressure", "cpu")); err == nil {
		if psiMilli, pErr := parseProcPressureCPU(string(raw)); pErr == nil {
			out.CPUPressureSomeAvg10Milli = psiMilli
		}
	} else if !isProcOptionalErr(err) {
		// Non-optional read errors still degrade gracefully to 0 without failing collection.
		out.CPUPressureSomeAvg10Milli = 0
	}

	diskPath := resolveDiskStatPath(opts.DiskPath, opts.DefaultGitDir)
	statFn := opts.StatfsFn
	if statFn == nil {
		statFn = linuxStatfsFreeBytes
	}
	if freeB, sErr := statFn(diskPath); sErr == nil {
		out.DiskFreeBytes = freeB
	}

	return out, nextCPU, nextIdlePct, nextHasIdle
}

func isProcOptionalErr(err error) bool {
	return os.IsNotExist(err) || os.IsPermission(err) || errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EOPNOTSUPP)
}

func parseProcLoadavg(raw string) (int64, error) {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return 0, errors.New("empty /proc/loadavg")
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("invalid /proc/loadavg 1m value %q", fields[0])
	}
	if v < 0 {
		return 0, nil
	}
	return int64(math.Round(v * 1000)), nil
}

func parseProcMeminfo(raw string) (memTotal, memAvail, swapUsed uint64, err error) {
	var (
		hasTotal, hasAvail                    bool
		totalKiB, availKiB, freeKiB           uint64
		buffersKiB, cachedKiB, reclaimableKiB uint64
		shmemKiB, swapTotalKiB, swapFreeKiB   uint64
	)
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		colon := strings.IndexByte(line, ':')
		if colon <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:colon])
		fields := strings.Fields(line[colon+1:])
		if len(fields) == 0 {
			continue
		}
		val, pErr := strconv.ParseUint(fields[0], 10, 64)
		if pErr != nil {
			continue
		}
		switch key {
		case "MemTotal":
			totalKiB = val
			hasTotal = true
		case "MemAvailable":
			availKiB = val
			hasAvail = true
		case "MemFree":
			freeKiB = val
		case "Buffers":
			buffersKiB = val
		case "Cached":
			cachedKiB = val
		case "SReclaimable":
			reclaimableKiB = val
		case "Shmem":
			shmemKiB = val
		case "SwapTotal":
			swapTotalKiB = val
		case "SwapFree":
			swapFreeKiB = val
		}
	}
	if !hasTotal {
		return 0, 0, 0, errors.New("missing MemTotal in /proc/meminfo")
	}
	memTotal = totalKiB * 1024
	if hasAvail {
		memAvail = availKiB * 1024
	} else {
		est := freeKiB + buffersKiB + cachedKiB + reclaimableKiB
		if est > shmemKiB {
			est -= shmemKiB
		} else {
			est = freeKiB
		}
		memAvail = est * 1024
	}
	if memAvail > memTotal {
		memAvail = memTotal
	}
	if swapTotalKiB > swapFreeKiB {
		swapUsed = (swapTotalKiB - swapFreeKiB) * 1024
	}
	return memTotal, memAvail, swapUsed, nil
}

func parseProcStatCPU(raw string) (procStatCPUSample, error) {
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 5 || fields[0] != "cpu" {
			continue
		}
		// Sum standard CPU columns [user, nice, system, idle, iowait, irq, softirq, steal].
		// Columns 9+ (guest, guest_nice) are already folded into user/nice by Linux.
		limit := len(fields) - 1
		if limit > 8 {
			limit = 8
		}
		var vals [8]uint64
		for i := 0; i < limit; i++ {
			v, err := strconv.ParseUint(fields[i+1], 10, 64)
			if err != nil {
				return procStatCPUSample{}, fmt.Errorf("invalid /proc/stat cpu column %d: %w", i, err)
			}
			vals[i] = v
		}
		var total uint64
		for i := 0; i < limit; i++ {
			total += vals[i]
		}
		idle := vals[3] + vals[4]
		return procStatCPUSample{
			valid: total > 0,
			total: total,
			idle:  idle,
		}, nil
	}
	return procStatCPUSample{}, errors.New("missing aggregate cpu line in /proc/stat")
}

func computeProcCPUIdlePct(prev, curr procStatCPUSample, prevIdlePct int, hasPrevIdle bool) (int, bool) {
	if !curr.valid || curr.total == 0 {
		return prevIdlePct, hasPrevIdle
	}
	var pct int
	if prev.valid && curr.total > prev.total && curr.idle >= prev.idle {
		deltaTotal := curr.total - prev.total
		deltaIdle := curr.idle - prev.idle
		pct = int((deltaIdle*100 + deltaTotal/2) / deltaTotal)
	} else if prev.valid && curr.total <= prev.total && hasPrevIdle {
		return clampIntRange(prevIdlePct, 0, 100), true
	} else {
		pct = int((curr.idle*100 + curr.total/2) / curr.total)
	}
	return clampIntRange(pct, 0, 100), true
}

func parseProcPressureCPU(raw string) (int64, error) {
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) == 0 || fields[0] != "some" {
			continue
		}
		for _, tok := range fields[1:] {
			if !strings.HasPrefix(tok, "avg10=") {
				continue
			}
			valStr := strings.TrimPrefix(tok, "avg10=")
			v, err := strconv.ParseFloat(valStr, 64)
			if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
				return 0, fmt.Errorf("invalid /proc/pressure/cpu avg10 %q", valStr)
			}
			if v < 0 {
				return 0, nil
			}
			return int64(math.Round(v * 1000)), nil
		}
	}
	return 0, errors.New("missing some avg10 in /proc/pressure/cpu")
}

func linuxStatfsFreeBytes(path string) (uint64, error) {
	target := findExistingStatPath(path)
	var st syscall.Statfs_t
	if err := syscall.Statfs(target, &st); err != nil {
		return 0, err
	}
	if st.Bsize <= 0 || st.Bavail == 0 {
		return 0, nil
	}
	bsize := uint64(st.Bsize)
	bavail := uint64(st.Bavail)
	if bavail > math.MaxUint64/bsize {
		return math.MaxUint64, nil
	}
	return bavail * bsize, nil
}
