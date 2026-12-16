package telemetry

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
)

// Usage keys are deliberately closed. Neither job metadata nor caller-provided
// labels are allowed in the dashboard or the optional local usage journal.
func usageKey(event string) bool {
	switch event {
	case "portus_compute_ok", "portus_compute_error", "portus_report_ok", "portus_report_error",
		"portus_publish_ok", "portus_publish_error", "portus_resumed_bytes", "portus_resumed_ok",
		"testis_ok", "testis_error", "forum_ok", "forum_error", "concordia_ok", "concordia_error",
		"speculum_outputs", "speculum_receipts", "compute_inline_ok", "compute_detached_ok", "speculum_verified":
		return true
	}
	return false
}

func (m *Metrics) usageSnapshot() map[string]uint64 {
	if !active(m) {
		return nil
	}
	counts := make(map[string]uint64)
	m.usage.Range(func(key, value any) bool {
		counts[key.(string)] = value.(*atomic.Uint64).Load()
		return true
	})
	return counts
}

func (m *Metrics) addUsage(event string, value uint64) {
	counter, _ := m.usage.LoadOrStore(event, new(atomic.Uint64))
	counter.(*atomic.Uint64).Add(value)
}

// RecordUsage counts operations in this process. An operator may also opt in
// to a private, bounded append log shared by local CLIs and the daemon.
// Logging failures never modify a computation, delivery or verification.
func RecordUsage(event string, value uint64) {
	if value == 0 || IsDisabled() || !usageKey(event) {
		return
	}
	m := Default()
	m.addUsage(event, value)
	if dir := os.Getenv("NECTERE_USAGE_DIR"); dir != "" {
		if !appendUsage(dir, event, value) {
			m.addUsage("usage_write_errors", 1)
		}
	}
}

var usageRevision = sync.OnceValue(func() string {
	rev := "unknown"
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" && len(s.Value) >= 12 && strings.Trim(s.Value, "0123456789abcdef") == "" {
				rev = s.Value[:12]
			}
			if s.Key == "vcs.modified" && s.Value == "true" {
				rev += "-dirty"
			}
		}
	}
	return rev
})

const maxUsageBytes = 8 << 20

func appendUsage(dir, event string, value uint64) bool {
	if !filepath.IsAbs(dir) {
		return false
	}
	st, err := os.Lstat(dir)
	if err != nil || !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return false
	}
	scope := os.Getenv("NECTERE_USAGE_SCOPE")
	switch scope {
	case "live", "exercise":
	default:
		scope = "unclassified"
	}
	if strings.HasSuffix(os.Args[0], ".test") {
		scope = "exercise"
	}
	path := filepath.Join(dir, "usage.jsonl")
	if fi, err := os.Lstat(path); err == nil && (!fi.Mode().IsRegular() || fi.Mode().Perm()&0077 != 0 || fi.Size() >= maxUsageBytes) {
		return false
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0600)
	if err != nil {
		return false
	}
	data, err := json.Marshal(struct {
		Build string `json:"build"`
		Scope string `json:"scope"`
		Event string `json:"event"`
		Value uint64 `json:"value"`
	}{usageRevision(), scope, event, value})
	if err == nil {
		_, err = f.Write(append(data, '\n'))
	}
	return f.Close() == nil && err == nil
}
