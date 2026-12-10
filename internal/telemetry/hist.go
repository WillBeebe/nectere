package telemetry

import (
	"sync/atomic"
	"time"
)

// DurationHist is a thread-safe, lock-free fixed-bucket histogram for durations.
type DurationHist struct {
	count   atomic.Uint64
	sumNs   atomic.Uint64
	maxNs   atomic.Uint64
	buckets [9]atomic.Uint64
}

var durationBounds = [8]int64{
	int64(1 * time.Millisecond),
	int64(5 * time.Millisecond),
	int64(25 * time.Millisecond),
	int64(100 * time.Millisecond),
	int64(500 * time.Millisecond),
	int64(2 * time.Second),
	int64(10 * time.Second),
	int64(60 * time.Second),
}

var durationLabels = [9]string{
	"<=1ms",
	"<=5ms",
	"<=25ms",
	"<=100ms",
	"<=500ms",
	"<=2s",
	"<=10s",
	"<=60s",
	">60s",
}

// DurationHistSnapshot is an immutable, JSON-serializable view of a DurationHist.
type DurationHistSnapshot struct {
	Count   uint64            `json:"count"`
	SumNs   uint64            `json:"sum_ns"`
	MaxNs   uint64            `json:"max_ns"`
	Buckets map[string]uint64 `json:"buckets"`
}

// Observe records a duration sample into the histogram. Safe on nil receiver.
func (h *DurationHist) Observe(d time.Duration) {
	if h == nil {
		return
	}
	ns := int64(d)
	if ns < 0 {
		ns = 0
	}
	uns := uint64(ns)
	h.count.Add(1)
	h.sumNs.Add(uns)
	updateMax(&h.maxNs, uns)

	idx := len(durationBounds)
	for i, bound := range durationBounds {
		if ns <= bound {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
}

// Snapshot returns a point-in-time copy of the histogram. Safe on nil receiver.
func (h *DurationHist) Snapshot() DurationHistSnapshot {
	if h == nil {
		return DurationHistSnapshot{}
	}
	buckets := make(map[string]uint64, len(durationLabels))
	for i, label := range durationLabels {
		if v := h.buckets[i].Load(); v > 0 {
			buckets[label] = v
		}
	}
	return DurationHistSnapshot{
		Count:   h.count.Load(),
		SumNs:   h.sumNs.Load(),
		MaxNs:   h.maxNs.Load(),
		Buckets: buckets,
	}
}

// ByteHist is a thread-safe, lock-free fixed-bucket histogram for byte sizes.
type ByteHist struct {
	count    atomic.Uint64
	sumBytes atomic.Uint64
	maxBytes atomic.Uint64
	buckets  [9]atomic.Uint64
}

var byteBounds = [8]int64{
	256,
	1 << 10,       // 1KB
	4 << 10,       // 4KB
	16 << 10,      // 16KB
	64 << 10,      // 64KB
	256 << 10,     // 256KB
	1 << 20,       // 1MB
	16 << 20,      // 16MB
}

var byteLabels = [9]string{
	"<=256B",
	"<=1KB",
	"<=4KB",
	"<=16KB",
	"<=64KB",
	"<=256KB",
	"<=1MB",
	"<=16MB",
	">16MB",
}

// ByteHistSnapshot is an immutable, JSON-serializable view of a ByteHist.
type ByteHistSnapshot struct {
	Count    uint64            `json:"count"`
	SumBytes uint64            `json:"sum_bytes"`
	MaxBytes uint64            `json:"max_bytes"`
	Buckets  map[string]uint64 `json:"buckets"`
}

// Observe records a byte-size sample into the histogram. Safe on nil receiver.
func (h *ByteHist) Observe(n int64) {
	if h == nil {
		return
	}
	if n < 0 {
		n = 0
	}
	un := uint64(n)
	h.count.Add(1)
	h.sumBytes.Add(un)
	updateMax(&h.maxBytes, un)

	idx := len(byteBounds)
	for i, bound := range byteBounds {
		if n <= bound {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
}

// Snapshot returns a point-in-time copy of the histogram. Safe on nil receiver.
func (h *ByteHist) Snapshot() ByteHistSnapshot {
	if h == nil {
		return ByteHistSnapshot{}
	}
	buckets := make(map[string]uint64, len(byteLabels))
	for i, label := range byteLabels {
		if v := h.buckets[i].Load(); v > 0 {
			buckets[label] = v
		}
	}
	return ByteHistSnapshot{
		Count:    h.count.Load(),
		SumBytes: h.sumBytes.Load(),
		MaxBytes: h.maxBytes.Load(),
		Buckets:  buckets,
	}
}

// DBSizeBucket maps a database byte size to a closed-vocabulary size bucket.
func DBSizeBucket(bytes int64) string {
	switch {
	case bytes < 1<<20:
		return "<1MB"
	case bytes < 10<<20:
		return "1-10MB"
	case bytes < 100<<20:
		return "10-100MB"
	case bytes < 1<<30:
		return "100MB-1GB"
	default:
		return ">=1GB"
	}
}

func updateMax(dst *atomic.Uint64, val uint64) {
	for {
		cur := dst.Load()
		if val <= cur {
			return
		}
		if dst.CompareAndSwap(cur, val) {
			return
		}
	}
}
