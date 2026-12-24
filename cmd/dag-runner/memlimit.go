package main

import (
	"fmt"
	"log"
	"math"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
)

const (
	// DefaultSoftMemLimitBytes sets the default Go soft memory limit when neither
	// GOMEMLIMIT nor NECTERE_MEM_LIMIT nor a tighter cgroup v2 limit is active.
	// 1 GiB prevents GC thrashing under heavy multi-swarm load (~100 MiB live heap)
	// while still preventing unbounded RSS growth; tighter cgroup v2 limits
	// automatically clamp below this ceiling.
	DefaultSoftMemLimitBytes int64 = 1 << 30
	minConfiguredMemLimit    int64 = 32 << 20
)

// parseByteLimit parses byte sizes like "64M", "64MiB", "128MB", "536870912", or "off".
func parseByteLimit(raw string) (bytes int64, off bool, ok bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false, false
	}
	low := strings.ToLower(s)
	if low == "off" || low == "none" || low == "0" || low == "max" {
		return math.MaxInt64, true, true
	}
	mult := int64(1)
	for _, suf := range []struct {
		s string
		m int64
	}{
		{"gib", 1 << 30}, {"gb", 1 << 30}, {"g", 1 << 30},
		{"mib", 1 << 20}, {"mb", 1 << 20}, {"m", 1 << 20},
		{"kib", 1 << 10}, {"kb", 1 << 10}, {"k", 1 << 10},
		{"b", 1},
	} {
		if strings.HasSuffix(low, suf.s) {
			low = strings.TrimSpace(strings.TrimSuffix(low, suf.s))
			mult = suf.m
			break
		}
	}
	n, err := strconv.ParseInt(low, 10, 64)
	if err != nil || n <= 0 {
		return 0, false, false
	}
	if n > math.MaxInt64/mult {
		return math.MaxInt64, false, true
	}
	return n * mult, false, true
}

func readCgroupV2MemoryMax(path string) (int64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	s := strings.TrimSpace(string(data))
	if s == "" || s == "max" {
		return 0, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

// resolveMemoryLimit computes the calibrated GOMEMLIMIT in bytes, returning
// (limit, source, shouldSet). Explicit GOMEMLIMIT always takes precedence.
func resolveMemoryLimit(goMemLimitEnv, nectereMemLimitEnv, cgroupMaxPath string) (int64, string, bool) {
	if strings.TrimSpace(goMemLimitEnv) != "" {
		return 0, "GOMEMLIMIT", false
	}
	if lim, off, ok := parseByteLimit(nectereMemLimitEnv); ok {
		if off {
			return math.MaxInt64, "NECTERE_MEM_LIMIT=off", true
		}
		if lim < minConfiguredMemLimit {
			lim = minConfiguredMemLimit
		}
		return lim, "NECTERE_MEM_LIMIT", true
	}
	if cgMax, ok := readCgroupV2MemoryMax(cgroupMaxPath); ok {
		// Leave 20% headroom below cgroup v2 MemoryMax for ELF RssFile + SQLite C-heap,
		// ensuring Go GC runs proactively without thrashing into OOMKill.
		target := int64(float64(cgMax) * 0.80)
		// Subtract estimated static RssFile/C-heap (~24 MiB) when cgroup is tight,
		// floored at 16 MiB so Go runtime never enters a death spiral.
		if cgMax <= 128<<20 {
			adj := cgMax - (24 << 20)
			if adj < target {
				target = adj
			}
			if target < 16<<20 {
				target = 16 << 20
			}
		}
		if target < DefaultSoftMemLimitBytes {
			return target, fmt.Sprintf("cgroup_v2(%dM)", cgMax>>20), true
		}
	}
	return DefaultSoftMemLimitBytes, "default", true
}

func configureMemoryLimit() {
	lim, src, shouldSet := resolveMemoryLimit(
		os.Getenv("GOMEMLIMIT"),
		os.Getenv("NECTERE_MEM_LIMIT"),
		"/sys/fs/cgroup/memory.max",
	)
	if !shouldSet {
		return
	}
	debug.SetMemoryLimit(lim)
	if lim == math.MaxInt64 {
		log.Printf("[dag-runner] Go memory limit disabled (%s)", src)
	} else {
		log.Printf("[dag-runner] Go soft memory limit set to %d MiB (%s)", lim>>20, src)
	}
}
