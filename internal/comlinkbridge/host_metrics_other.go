//go:build !linux

package comlinkbridge

import "runtime"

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
	if opts.StatfsFn != nil {
		diskPath := resolveDiskStatPath(opts.DiskPath, opts.DefaultGitDir)
		if freeB, err := opts.StatfsFn(diskPath); err == nil {
			out.DiskFreeBytes = freeB
		}
	}
	return out, prevCPU, prevIdlePct, hasPrevIdle
}
