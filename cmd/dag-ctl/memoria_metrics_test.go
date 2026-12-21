package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
)

func testMemoriaServerDeps(srvURL, token string) (memoriaDeps, error) {
	u, err := url.Parse(srvURL)
	if err != nil {
		return memoriaDeps{}, err
	}
	port, err := strconv.Atoi(u.Port())
	if err != nil {
		return memoriaDeps{}, err
	}
	return memoriaDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) {
			return &mcp.RuntimeInfo{Port: port, Token: token}, nil
		},
		newHTTPClient: func() *http.Client {
			return &http.Client{}
		},
	}, nil
}

func TestMemoriaMetrics_CLIValidation(t *testing.T) {
	var loadCalled atomic.Bool
	deps := memoriaDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) {
			loadCalled.Store(true)
			return nil, errors.New("should not be reached")
		},
		newHTTPClient: func() *http.Client { return &http.Client{} },
	}

	for _, args := range [][]string{
		nil,
		{"unknown"},
		{"metrics", "extra-pos"},
		{"metrics", "--since", ""},
		{"metrics", "--since", "0"},
		{"metrics", "--since", "0d"},
		{"metrics", "--since", "-5m"},
		{"metrics", "--since", "+7d"},
		{"metrics", "--since", "31d"},
		{"metrics", "--since", "721h"},
		{"metrics", "--since", "not-a-duration"},
	} {
		var out bytes.Buffer
		if err := runMemoriaWithDeps(args, &out, deps); err == nil {
			t.Fatalf("args %v expected validation error, got nil", args)
		}
	}
	if loadCalled.Load() {
		t.Fatal("invalid CLI args must fail before runtime discovery")
	}

	var helpOut bytes.Buffer
	if err := runMemoriaWithDeps([]string{"help"}, &helpOut, deps); !errors.Is(err, flag.ErrHelp) || !strings.Contains(helpOut.String(), "memoria metrics") {
		t.Fatalf("help err=%v out=%q", err, helpOut.String())
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestMemoriaMetrics_OfflineNeverAutostartsOrTouchesSQLite(t *testing.T) {
	emptyDir := t.TempDir()
	t.Setenv("NECTERE_DATA_DIR", emptyDir)
	t.Setenv("HOME", emptyDir)
	t.Setenv("XDG_DATA_HOME", emptyDir)

	// Case 1: loadRuntime reports no running daemon -> fails closed as unavailable without HTTP or autostart.
	depsNoRuntime := memoriaDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) {
			return nil, errors.New("no active dag-runner runtime")
		},
		newHTTPClient: func() *http.Client {
			return &http.Client{
				Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
					t.Fatal("HTTP transport must not be called when daemon runtime discovery fails")
					return nil, errors.New("unexpected transport call")
				}),
			}
		},
	}
	var out bytes.Buffer
	err := runMemoriaWithDeps([]string{"metrics", "--since", "24h"}, &out, depsNoRuntime)
	if err == nil || !strings.Contains(err.Error(), "metrics history unavailable") {
		t.Fatalf("offline error = %v, want metrics history unavailable", err)
	}
	entries, readErr := os.ReadDir(emptyDir)
	if readErr != nil {
		t.Fatalf("ReadDir: %v", readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("offline query created unexpected files in data dir: %v", entries)
	}

	// Case 2: stale runtime where daemon transport fails -> unavailable without arbitrary socket dials.
	depsUnreachable := memoriaDeps{
		loadRuntime: func() (*mcp.RuntimeInfo, error) {
			return &mcp.RuntimeInfo{Port: 18080, Token: "tok"}, nil
		},
		newHTTPClient: func() *http.Client {
			return &http.Client{
				Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					if r.Header.Get("X-Sidecar-Token") != "tok" {
						t.Errorf("X-Sidecar-Token = %q, want tok", r.Header.Get("X-Sidecar-Token"))
					}
					return nil, errors.New("connection refused")
				}),
			}
		},
	}
	if err := runMemoriaWithDeps([]string{"metrics", "--json"}, io.Discard, depsUnreachable); err == nil || !strings.Contains(err.Error(), "metrics history unavailable") {
		t.Fatalf("unreachable daemon err = %v, want unavailable", err)
	}
}

func TestMemoriaMetrics_Server503Unavailable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":"metrics history unavailable"}`+"\n")
	}))
	defer srv.Close()

	deps, err := testMemoriaServerDeps(srv.URL, "tok-503")
	if err != nil {
		t.Fatalf("deps: %v", err)
	}
	for _, args := range [][]string{
		{"metrics"},
		{"metrics", "--json"},
	} {
		var out bytes.Buffer
		err := runMemoriaWithDeps(args, &out, deps)
		if err == nil || !strings.Contains(err.Error(), "metrics history unavailable") {
			t.Fatalf("args %v err=%v, want metrics history unavailable", args, err)
		}
	}
}

func TestMemoriaMetrics_ZeroObservationsReportsUnavailableNotZero(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
  "values": {},
  "roots": 0,
  "tasks": 0,
  "accepted": 0,
  "gaps": 0,
  "incomplete_boots": 0,
  "elapsed": [0, 0, 0, 0],
  "rework": [0, 0, 0, 0],
  "covered_ms": 0,
  "mcp_error_rate": null,
  "p95_buckets": {},
  "source": "daemon_all",
  "root_source": "live_completed_roots",
  "health": {"readable": true, "stopped": false, "age_ms": 0, "bytes": 4096, "write_failures": 0, "conflicts": 0, "deferred": 0}
}`+"\n")
	}))
	defer srv.Close()

	deps, err := testMemoriaServerDeps(srv.URL, "tok-empty")
	if err != nil {
		t.Fatalf("deps: %v", err)
	}

	var humanOut bytes.Buffer
	if err := runMemoriaWithDeps([]string{"metrics", "--since", "24h"}, &humanOut, deps); err != nil {
		t.Fatalf("human zero-obs err = %v", err)
	}
	human := humanOut.String()
	if !strings.Contains(human, "unavailable") {
		t.Fatalf("zero observations must report unavailable, got:\n%s", human)
	}
	if strings.Contains(human, "0.00%") || strings.Contains(human, "mcp_calls:") {
		t.Fatalf("zero observations must not render metric zeros as observed:\n%s", human)
	}
	if !strings.Contains(human, "readable=true stopped=false") || !strings.Contains(human, "bytes=4096") {
		t.Fatalf("expected readable/stopped/bytes in output:\n%s", human)
	}

	var jsonOut bytes.Buffer
	if err := runMemoriaWithDeps([]string{"metrics", "--since", "24h", "--json"}, &jsonOut, deps); err != nil {
		t.Fatalf("json zero-obs err = %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(jsonOut.Bytes(), &parsed); err != nil {
		t.Fatalf("json output invalid: %v\n%s", err, jsonOut.String())
	}
	if _, ok := parsed["covered_ms"]; !ok {
		t.Fatalf("missing covered_ms in json output: %s", jsonOut.String())
	}

	// Stopped corrupt writer with readable=false stopped=true -> unavailable with readable/stopped flags
	stoppedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"values":{},"roots":0,"tasks":0,"accepted":0,"gaps":0,"incomplete_boots":0,"elapsed":[0,0,0,0],"rework":[0,0,0,0],"covered_ms":0,"mcp_error_rate":null,"p95_buckets":{},"source":"daemon_all","root_source":"live_completed_roots","health":{"readable":false,"stopped":true,"bytes":8192,"write_failures":1,"conflicts":1,"deferred":0}}`+"\n")
	}))
	defer stoppedSrv.Close()
	stoppedDeps, err := testMemoriaServerDeps(stoppedSrv.URL, "tok-stopped")
	if err != nil {
		t.Fatalf("stoppedDeps: %v", err)
	}
	var stoppedOut bytes.Buffer
	if err := runMemoriaWithDeps([]string{"metrics", "--since", "24h"}, &stoppedOut, stoppedDeps); err != nil {
		t.Fatalf("human stopped err = %v", err)
	}
	for _, want := range []string{"unavailable (writer stopped)", "readable=false stopped=true", "write_failures=1"} {
		if !strings.Contains(stoppedOut.String(), want) {
			t.Fatalf("stopped output missing %q:\n%s", want, stoppedOut.String())
		}
	}
}

func TestMemoriaMetrics_JSONAndHumanRenderingAndAuthHeaders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("method = %s, want GET", r.Method)
		}
		if r.URL.Path != "/api/memoria/metrics" {
			t.Errorf("path = %s, want /api/memoria/metrics", r.URL.Path)
		}
		if got := r.URL.Query().Get("since"); got != "7d" {
			t.Errorf("since query = %q, want 7d", got)
		}
		if got := r.Header.Get("X-Sidecar-Token"); got != "tok-secret-123" {
			t.Errorf("X-Sidecar-Token = %q, want tok-secret-123", got)
		}
		if r.Header.Get("Authorization") != "" || r.URL.Query().Has("token") {
			t.Errorf("must use X-Sidecar-Token only, got auth=%q query=%q", r.Header.Get("Authorization"), r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{
  "values": {
    "counters": {"mcp_calls": 145, "mcp_errors": 3, "launches": 4},
    "gauges": {"cog_inflight": 2},
    "histograms": {
      "mcp_latency": [100, 30, 10, 4, 1, 0, 0, 0, 0],
      "comlink_bytes": [18, 2, 0, 0, 0, 0, 0, 0, 0]
    }
  },
  "roots": 4,
  "tasks": 12,
  "accepted": 10,
  "gaps": 2,
  "incomplete_boots": 1,
  "elapsed": [6, 3, 1, 0],
  "rework": [7, 2, 1, 0],
  "start_ms": 1700000000000,
  "end_ms": 1700604800000,
  "covered_ms": 604800000,
  "mcp_error_rate": 0.020689655172413793,
  "p95_buckets": {"mcp_latency": "(100ms,500ms]", "comlink_bytes": "(256B,1KiB]"},
  "source": "daemon_all",
  "root_source": "live_completed_roots",
  "health": {"readable": true, "stopped": false, "last_commit_ms": 1700604798000, "age_ms": 1500, "bytes": 16384, "write_failures": 0, "conflicts": 1, "deferred": 2}
}`+"\n")
	}))
	defer srv.Close()

	deps, err := testMemoriaServerDeps(srv.URL, "tok-secret-123")
	if err != nil {
		t.Fatalf("deps: %v", err)
	}

	var jsonOut bytes.Buffer
	if err := runMemoriaWithDeps([]string{"metrics", "--since", "7d", "--json"}, &jsonOut, deps); err != nil {
		t.Fatalf("--json err = %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(jsonOut.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal --json output: %v\n%s", err, jsonOut.String())
	}
	for _, key := range []string{
		"values", "roots", "tasks", "accepted", "gaps", "incomplete_boots",
		"elapsed", "rework", "start_ms", "end_ms", "covered_ms",
		"mcp_error_rate", "p95_buckets", "source", "root_source", "health",
	} {
		if _, ok := payload[key]; !ok {
			t.Fatalf("missing top-level JSON key %q in:\n%s", key, jsonOut.String())
		}
	}

	var humanOut bytes.Buffer
	if err := runMemoriaWithDeps([]string{"metrics", "--since", "7d"}, &humanOut, deps); err != nil {
		t.Fatalf("human err = %v", err)
	}
	human := humanOut.String()
	for _, want := range []string{
		"source=daemon_all",
		"root_source=live_completed_roots",
		"2023-11-14T22:13:20Z..2023-11-21T22:13:20Z",
		"gaps=2 incomplete_boots=1",
		"2.07% (3/145 calls)",
		"mcp_latency: p95=(100ms,500ms] (n=145)",
		"comlink_bytes: p95=(256B,1KiB] (n=20)",
		"rework=[0:7, 1:2, 2+:1, unknown:0]",
		"readable=true stopped=false",
		"bytes=16384 write_failures=0 conflicts=1 deferred=2",
	} {
		if !strings.Contains(human, want) {
			t.Fatalf("human output missing %q:\n%s", want, human)
		}
	}
}

func TestMemoriaMetricsCheckpointFault(t *testing.T) {
	var report memoriaMetricsReport
	if err := json.Unmarshal([]byte(`{"health":{"readable":true,"checkpoints_stopped":true,"earliest_ms":1000}}`), &report); err != nil {
		t.Fatal(err)
	}
	got := formatMemoriaHealth(report.Health)
	if !strings.Contains(got, "readable=true stopped=false checkpoints_stopped=true earliest=1970-01-01T00:00:01Z") {
		t.Fatal(got)
	}
}
