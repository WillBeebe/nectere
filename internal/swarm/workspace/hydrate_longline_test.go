package workspace

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

// A single over-long room-log line must not truncate replay of later events;
// otherwise busSeq/lastHash regress and the next publish reuses a Seq.
func TestHydrateRoom_SkipsOversizedLineAndReplaysRest(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	wb := newWorkspaceBus(t.TempDir(), func() time.Time { return now })
	defer wb.close()

	const ws = "/tmp/ws-longline"
	dir, logPath := wb.roomLogPath(ws)
	if logPath == "" {
		t.Fatal("empty room log path")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	line := func(seq uint64, hash string) string {
		b, err := json.Marshal(WorkspaceEvent{Seq: seq, EntrySHA256: hash})
		if err != nil {
			t.Fatal(err)
		}
		return string(b) + "\n"
	}
	var sb strings.Builder
	sb.WriteString(line(1, "h1"))
	sb.WriteString(`{"seq":2,"pad":"` + strings.Repeat("x", 5<<20) + "\"}\n") // > 4 MiB
	sb.WriteString(line(3, "h3"))
	sb.WriteString(strings.TrimSuffix(line(4, "h4"), "\n")) // no trailing newline
	if err := os.WriteFile(logPath, []byte(sb.String()), 0o600); err != nil {
		t.Fatal(err)
	}

	r := wb.hydrateRoom(ws)
	if r == nil {
		t.Fatal("hydrateRoom returned nil")
	}
	wb.mu.Lock()
	defer wb.mu.Unlock()
	if r.busSeq != 4 || r.lastHash != "h4" {
		t.Fatalf("busSeq=%d lastHash=%q, want 4 and h4", r.busSeq, r.lastHash)
	}
}
