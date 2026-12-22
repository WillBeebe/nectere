package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/metricmemory"
	m "github.com/WillBeebe/nectere/v2/internal/metricmemory/frame"
	"github.com/WillBeebe/nectere/v2/internal/server"
)

// Exercise the production SQLite registration and recovery with a real process
// exit. The child deliberately omits Close and the final sample, leaving a WAL
// and an unclosed boot, as after a crash following a successful commit.
func TestMetricsHistoryInterruptedRunner(t *testing.T) {
	const child = "NECTERE_TEST_HISTORY_CHILD_DIR"
	if dir := os.Getenv(child); dir != "" {
		db, err := metricmemory.Open(t.Context(), dir)
		if err != nil {
			t.Fatal(err)
		}
		writeBoot(t, db, strings.Repeat("a", 32), 100, 130, false)
		os.Exit(17)
	}
	dir := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMetricsHistoryInterruptedRunner$")
	cmd.Env = append(os.Environ(), child+"="+dir)
	out, err := cmd.CombinedOutput()
	if err == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 17 {
		t.Fatalf("unexpected helper exit: %v %s", err, out)
	}
	db, err := metricmemory.Open(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}

	writeBoot(t, db, strings.Repeat("b", 32), 0, 7, true)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// Read the prior boots over the real operator route, including production
	// JSON embedding and daemon-only SQLite registration, without a live daemon.
	t.Setenv("NECTERE_MEMORIA_METRICS", "local")
	t.Setenv("NECTERE_TELEMETRY_DISABLED", "")
	t.Setenv("ANTIGRAVITY_TELEMETRY_DISABLED", "")
	svc := metricmemory.Start(dir, metricmemory.Roots{})
	defer svc.Close()
	const token = "test-local-operator"
	srv := server.New(server.Config{Token: token, DataDir: dir})
	defer srv.Close()
	srv.SetMetricsHistory(svc.Query)
	handler := srv.Handler()
	deadline := time.Now().Add(5 * time.Second)
	for {
		req := httptest.NewRequest(http.MethodGet, "/api/memoria/metrics?since=1h", nil)
		req.RemoteAddr = "127.0.0.1:12345"
		req.Header.Set("X-Sidecar-Token", token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code == http.StatusServiceUnavailable && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		var r struct {
			m.Report
			Source string `json:"source"`
			Health struct {
				Readable bool `json:"readable"`
			} `json:"health"`
		}
		if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &r) != nil || !r.Health.Readable || r.Source != "daemon_all" || r.IncompleteBoots != 1 || r.Values.Counters["mcp_calls"] != 37 {
			t.Fatalf("unexpected recovery: %d %s", rec.Code, rec.Body.String())
		}
		break
	}
}

func writeBoot(t *testing.T, db *metricmemory.Store, id string, baseline, end uint64, final bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	now := time.Now().UnixMilli()
	s := m.Sample{Boot: id, StartMS: now - 1, EndMS: now - 1, Values: m.Values{Counters: map[string]uint64{"mcp_calls": baseline}}}
	if err := db.Put(ctx, s); err != nil {
		t.Fatal(err)
	}
	s.Seq, s.EndMS, s.ElapsedMS, s.Final = 1, now, 1, final
	s.Values.Counters["mcp_calls"] = end
	if err := db.Put(ctx, s); err != nil {
		t.Fatal(err)
	}
}
