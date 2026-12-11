package telemetry

import (
	"sync/atomic"
	"time"
)

var (
	durBounds  = [8]int64{int64(time.Millisecond), int64(5 * time.Millisecond), int64(25 * time.Millisecond), int64(100 * time.Millisecond), int64(500 * time.Millisecond), int64(2 * time.Second), int64(10 * time.Second), int64(60 * time.Second)}
	durLabels  = [9]string{"<=1ms", "<=5ms", "<=25ms", "<=100ms", "<=500ms", "<=2s", "<=10s", "<=60s", ">60s"}
	byteBounds = [8]int64{256, 1 << 10, 4 << 10, 16 << 10, 64 << 10, 256 << 10, 1 << 20, 16 << 20}
	byteLabels = [9]string{"<=256B", "<=1KB", "<=4KB", "<=16KB", "<=64KB", "<=256KB", "<=1MB", "<=16MB", ">16MB"}
)

type fixedHist struct {
	count, sum, max atomic.Uint64
	buckets         [9]atomic.Uint64
}

func (h *fixedHist) observe(v int64, bounds *[8]int64) {
	uv := uint64(max(v, 0))
	h.count.Add(1)
	h.sum.Add(uv)
	for cur := h.max.Load(); uv > cur && !h.max.CompareAndSwap(cur, uv); cur = h.max.Load() {
	}
	idx := len(bounds)
	for i, b := range bounds {
		if v <= b {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
}

func (h *fixedHist) snapshot(labels *[9]string) (uint64, uint64, uint64, map[string]uint64) {
	buckets := make(map[string]uint64, len(labels))
	for i, l := range labels {
		if v := h.buckets[i].Load(); v > 0 {
			buckets[l] = v
		}
	}
	return h.count.Load(), h.sum.Load(), h.max.Load(), buckets
}

type DurationHist struct{ fixedHist }
type DurationHistSnapshot struct {
	Count   uint64            `json:"count"`
	SumNs   uint64            `json:"sum_ns"`
	MaxNs   uint64            `json:"max_ns"`
	Buckets map[string]uint64 `json:"buckets"`
}

func (h *DurationHist) Observe(d time.Duration) {
	if h != nil {
		h.observe(int64(d), &durBounds)
	}
}
func (h *DurationHist) Snapshot() DurationHistSnapshot {
	if h == nil {
		return DurationHistSnapshot{}
	}
	c, s, m, b := h.snapshot(&durLabels)
	return DurationHistSnapshot{c, s, m, b}
}

type ByteHist struct{ fixedHist }
type ByteHistSnapshot struct {
	Count    uint64            `json:"count"`
	SumBytes uint64            `json:"sum_bytes"`
	MaxBytes uint64            `json:"max_bytes"`
	Buckets  map[string]uint64 `json:"buckets"`
}

func (h *ByteHist) Observe(n int64) {
	if h != nil {
		h.observe(n, &byteBounds)
	}
}
func (h *ByteHist) Snapshot() ByteHistSnapshot {
	if h == nil {
		return ByteHistSnapshot{}
	}
	c, s, m, b := h.snapshot(&byteLabels)
	return ByteHistSnapshot{c, s, m, b}
}

func DBSizeBucket(bytes int64) string {
	for _, b := range []struct {
		max   int64
		label string
	}{{1 << 20, "<1MB"}, {10 << 20, "1-10MB"}, {100 << 20, "10-100MB"}, {1 << 30, "100MB-1GB"}} {
		if bytes < b.max {
			return b.label
		}
	}
	return ">=1GB"
}
