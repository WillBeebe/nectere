package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/daemon"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

func buildMockDagRunnerBinary(t *testing.T) string {
	t.Helper()
	binDir := t.TempDir()
	binPath := filepath.Join(binDir, "dag-runner")

	const mockPy = `#!/usr/bin/env python3
import http.server
import json
import os
import signal
import sys
import threading
import time

data_dir = os.environ.get("NECTERE_DATA_DIR") or os.environ.get("PLUGIN_DATA") or "."
host = os.environ.get("NECTERE_HOST", "")
for arg in sys.argv[1:]:
    if arg.startswith("--host="):
        host = arg[len("--host="):]

port = int(os.environ.get("ANTIGRAVITY_SIDECAR_WEB_PORT", "0") or "0")
token = f"ctl-tok-{os.getpid()}"

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/api/health":
            if self.headers.get("X-Sidecar-Token") != token:
                self.send_response(401)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"status":"ok"}')
            return
        self.send_response(404)
        self.end_headers()
    def log_message(self, fmt, *args):
        pass

srv = http.server.ThreadingHTTPServer(("127.0.0.1", port), Handler)
actual_port = srv.server_address[1]
rt = {
    "port": actual_port,
    "token": token,
    "host": host,
    "pid": os.getpid(),
    "started_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
}
rt_path = os.path.join(data_dir, "runtime.json")
tmp_path = f"{rt_path}.tmp.{os.getpid()}"
with open(tmp_path, "w", encoding="utf-8") as f:
    json.dump(rt, f)
os.replace(tmp_path, rt_path)

def shutdown_handler(signum, frame):
    threading.Thread(target=srv.shutdown, daemon=True).start()

signal.signal(signal.SIGTERM, shutdown_handler)
signal.signal(signal.SIGINT, shutdown_handler)
srv.serve_forever()
`
	if err := os.WriteFile(binPath, []byte(mockPy), 0o700); err != nil {
		t.Fatalf("write mock dag-runner script: %v", err)
	}
	return binPath
}

func TestDaemonCLI_LifecycleAndFlags(t *testing.T) {
	runner := buildMockDagRunnerBinary(t)
	dataDir := t.TempDir()
	t.Cleanup(func() {
		var sink bytes.Buffer
		_ = runDaemon([]string{"stop", "--host", "codex", "--data-dir", dataDir}, &sink)
	})

	// 1. Validation errors.
	for _, bad := range [][]string{
		{},
		{"unknown-sub"},
		{"status", "--host", "bogus"},
		{"status", "extra-arg"},
		{"url", "--host", "codex", "--data-dir", dataDir},
	} {
		var out bytes.Buffer
		if err := runDaemon(bad, &out); err == nil {
			t.Fatalf("expected error for runDaemon(%v), got output %q", bad, out.String())
		}
	}

	// 2. Status when stopped.
	var statusBuf bytes.Buffer
	if err := runDaemon([]string{"status", "--host", "codex", "--data-dir", dataDir, "--json"}, &statusBuf); err != nil {
		t.Fatalf("daemon status stopped: %v", err)
	}
	var rep daemon.StatusReport
	if err := json.Unmarshal(statusBuf.Bytes(), &rep); err != nil {
		t.Fatalf("unmarshal stopped status: %v (%s)", err, statusBuf.String())
	}
	if rep.Running || rep.Healthy || rep.Host != "codex" {
		t.Fatalf("unexpected stopped status: %+v", rep)
	}

	// 3. Start daemon.
	var startBuf bytes.Buffer
	if err := runDaemon([]string{"start", "--host", "codex", "--data-dir", dataDir, "--runner", runner, "--json"}, &startBuf); err != nil {
		t.Fatalf("daemon start: %v", err)
	}
	var startResp struct {
		Running      bool   `json:"running"`
		Started      bool   `json:"started"`
		Host         string `json:"host"`
		PID          int    `json:"pid"`
		Port         int    `json:"port"`
		DashboardURL string `json:"dashboard_url"`
	}
	if err := json.Unmarshal(startBuf.Bytes(), &startResp); err != nil {
		t.Fatalf("unmarshal start json: %v (%s)", err, startBuf.String())
	}
	if !startResp.Running || !startResp.Started || startResp.Host != "codex" || startResp.PID <= 0 || startResp.Port <= 0 || !strings.Contains(startResp.DashboardURL, "?token=") {
		t.Fatalf("unexpected start response: %+v", startResp)
	}

	// 4. Ensure alias reuses running daemon.
	var ensureBuf bytes.Buffer
	if err := runDaemon([]string{"ensure", "--host", "codex", "--data-dir", dataDir, "--runner", runner, "--json"}, &ensureBuf); err != nil {
		t.Fatalf("daemon ensure: %v", err)
	}
	var ensureResp struct {
		Running bool `json:"running"`
		Started bool `json:"started"`
		PID     int  `json:"pid"`
		Port    int  `json:"port"`
	}
	if err := json.Unmarshal(ensureBuf.Bytes(), &ensureResp); err != nil {
		t.Fatalf("unmarshal ensure json: %v", err)
	}
	if !ensureResp.Running || ensureResp.Started || ensureResp.PID != startResp.PID || ensureResp.Port != startResp.Port {
		t.Fatalf("unexpected ensure response: %+v (start=%+v)", ensureResp, startResp)
	}

	// 5. Status (both flag-before-subcommand JSON and plain text).
	var flagBeforeBuf bytes.Buffer
	if err := runDaemon([]string{"--host", "codex", "--data-dir", dataDir, "status", "--json"}, &flagBeforeBuf); err != nil {
		t.Fatalf("daemon status flags-before-sub: %v", err)
	}
	var liveRep daemon.StatusReport
	if err := json.Unmarshal(flagBeforeBuf.Bytes(), &liveRep); err != nil {
		t.Fatalf("unmarshal live status: %v", err)
	}
	if !liveRep.Running || !liveRep.Healthy || liveRep.PID != startResp.PID || liveRep.Port != startResp.Port {
		t.Fatalf("unexpected live status: %+v", liveRep)
	}

	var prettyBuf bytes.Buffer
	if err := runDaemon([]string{"status", "--host", "codex", "--data-dir", dataDir}, &prettyBuf); err != nil {
		t.Fatalf("daemon status pretty: %v", err)
	}
	if !strings.Contains(prettyBuf.String(), "Nectere daemon: running") {
		t.Fatalf("unexpected pretty status: %q", prettyBuf.String())
	}

	// 6. URL command (plain and JSON with --swarm).
	var urlBuf bytes.Buffer
	if err := runDaemon([]string{"url", "--host", "codex", "--data-dir", dataDir, "--swarm", "swm-abc"}, &urlBuf); err != nil {
		t.Fatalf("daemon url: %v", err)
	}
	gotURL := strings.TrimSpace(urlBuf.String())
	if !strings.HasPrefix(gotURL, "http://127.0.0.1:") || !strings.Contains(gotURL, "?token=") || !strings.Contains(gotURL, "&swarm=swm-abc") {
		t.Fatalf("unexpected daemon url %q", gotURL)
	}

	var urlJSONBuf bytes.Buffer
	if err := runDaemon([]string{"url", "--host", "codex", "--data-dir", dataDir, "--swarm-id", "swm-abc", "--json"}, &urlJSONBuf); err != nil {
		t.Fatalf("daemon url --json: %v", err)
	}
	var urlResp struct {
		URL     string `json:"url"`
		Host    string `json:"host"`
		Port    int    `json:"port"`
		PID     int    `json:"pid"`
		SwarmID string `json:"swarm_id"`
	}
	if err := json.Unmarshal(urlJSONBuf.Bytes(), &urlResp); err != nil {
		t.Fatalf("unmarshal url json: %v", err)
	}
	if urlResp.URL != gotURL || urlResp.Host != "codex" || urlResp.Port != startResp.Port || urlResp.SwarmID != "swm-abc" {
		t.Fatalf("unexpected url json resp: %+v", urlResp)
	}

	// 7. Stop daemon + idempotent second stop.
	var stopBuf bytes.Buffer
	if err := runDaemon([]string{"stop", "--host", "codex", "--data-dir", dataDir, "--json"}, &stopBuf); err != nil {
		t.Fatalf("daemon stop: %v", err)
	}
	var stopResp struct {
		Stopped bool `json:"stopped"`
	}
	if err := json.Unmarshal(stopBuf.Bytes(), &stopResp); err != nil || !stopResp.Stopped {
		t.Fatalf("expected stopped=true, got err=%v out=%s", err, stopBuf.String())
	}

	var stopAgainBuf bytes.Buffer
	if err := runDaemon([]string{"stop", "--host", "codex", "--data-dir", dataDir, "--json"}, &stopAgainBuf); err != nil {
		t.Fatalf("daemon stop idempotent: %v", err)
	}
	var stopAgainResp struct {
		Stopped bool `json:"stopped"`
	}
	if err := json.Unmarshal(stopAgainBuf.Bytes(), &stopAgainResp); err != nil || stopAgainResp.Stopped {
		t.Fatalf("expected stopped=false on idempotent stop, got err=%v out=%s", err, stopAgainBuf.String())
	}
}

func TestDaemonStatusUsesPublicHostNameAndStableJSONID(t *testing.T) {
	args := []string{"status", "--host", daemon.HostAntigravity, "--data-dir", t.TempDir()}
	var plain, raw bytes.Buffer
	if err := runDaemon(args, &plain); err != nil || !strings.Contains(plain.String(), "host=antigravity,") {
		t.Fatalf("daemon status: %q, %v", plain.String(), err)
	}
	if err := runDaemon(append(args, "--json"), &raw); err != nil {
		t.Fatal(err)
	}
	var report daemon.StatusReport
	if err := json.Unmarshal(raw.Bytes(), &report); err != nil || report.Host != daemon.HostAntigravity {
		t.Fatalf("daemon status JSON: %s, %v", raw.Bytes(), err)
	}
}

func TestDaemonCLI_CursorHostLifecycle(t *testing.T) {
	runner := buildMockDagRunnerBinary(t)
	dataDir := t.TempDir()
	t.Cleanup(func() {
		var sink bytes.Buffer
		_ = runDaemon([]string{"stop", "--host", "cursor", "--data-dir", dataDir}, &sink)
	})

	// Usage error must advertise claude and opencode alongside auto|antigravity|codex|cursor.
	var usageBuf bytes.Buffer
	if err := runDaemon(nil, &usageBuf); err == nil || !strings.Contains(err.Error(), "auto|antigravity|codex|cursor|claude|opencode") {
		t.Fatalf("expected usage with claude|opencode hosts, got err=%v", err)
	}

	var startBuf bytes.Buffer
	if err := runDaemon([]string{"start", "--host", "cursor", "--data-dir", dataDir, "--runner", runner, "--json"}, &startBuf); err != nil {
		t.Fatalf("daemon start --host cursor: %v", err)
	}
	var startResp struct {
		Running      bool   `json:"running"`
		Started      bool   `json:"started"`
		Host         string `json:"host"`
		PID          int    `json:"pid"`
		Port         int    `json:"port"`
		DashboardURL string `json:"dashboard_url"`
	}
	if err := json.Unmarshal(startBuf.Bytes(), &startResp); err != nil {
		t.Fatalf("unmarshal cursor start json: %v (%s)", err, startBuf.String())
	}
	if !startResp.Running || !startResp.Started || startResp.Host != daemon.HostCursor || startResp.PID <= 0 || startResp.Port <= 0 {
		t.Fatalf("unexpected cursor start resp: %+v", startResp)
	}

	var statusBuf bytes.Buffer
	if err := runDaemon([]string{"status", "--host", "cursor", "--data-dir", dataDir, "--json"}, &statusBuf); err != nil {
		t.Fatalf("daemon status --host cursor: %v", err)
	}
	var rep daemon.StatusReport
	if err := json.Unmarshal(statusBuf.Bytes(), &rep); err != nil || !rep.Running || !rep.Healthy || rep.Host != daemon.HostCursor {
		t.Fatalf("unexpected cursor status: rep=%+v err=%v", rep, err)
	}

	var urlBuf bytes.Buffer
	if err := runDaemon([]string{"url", "--host", "cursor", "--data-dir", dataDir, "--swarm", "swm-cur", "--json"}, &urlBuf); err != nil {
		t.Fatalf("daemon url --host cursor: %v", err)
	}
	var urlResp struct {
		URL     string `json:"url"`
		Host    string `json:"host"`
		SwarmID string `json:"swarm_id"`
	}
	if err := json.Unmarshal(urlBuf.Bytes(), &urlResp); err != nil || urlResp.Host != daemon.HostCursor || urlResp.SwarmID != "swm-cur" || !strings.Contains(urlResp.URL, "&swarm=swm-cur") {
		t.Fatalf("unexpected cursor url resp: %+v err=%v", urlResp, err)
	}

	var stopBuf bytes.Buffer
	if err := runDaemon([]string{"stop", "--host", "cursor", "--data-dir", dataDir, "--json"}, &stopBuf); err != nil {
		t.Fatalf("daemon stop --host cursor: %v", err)
	}
	var stopResp struct {
		Stopped bool `json:"stopped"`
	}
	if err := json.Unmarshal(stopBuf.Bytes(), &stopResp); err != nil || !stopResp.Stopped {
		t.Fatalf("expected stopped=true, got err=%v out=%s", err, stopBuf.String())
	}
}

func TestDaemonCLI_ClaudeAndOpenCodeHostLifecycle(t *testing.T) {
	runner := buildMockDagRunnerBinary(t)

	for _, tc := range []struct {
		flagHost string
		wantHost string
	}{
		{"claude", daemon.HostClaude},
		{"claude-code", daemon.HostClaude},
		{"opencode", daemon.HostOpenCode},
		{"opencode-cli", daemon.HostOpenCode},
	} {
		t.Run(tc.flagHost, func(t *testing.T) {
			dataDir := t.TempDir()
			t.Cleanup(func() {
				var sink bytes.Buffer
				_ = runDaemon([]string{"stop", "--host", tc.flagHost, "--data-dir", dataDir}, &sink)
			})

			var startBuf bytes.Buffer
			if err := runDaemon([]string{"start", "--host", tc.flagHost, "--data-dir", dataDir, "--runner", runner, "--json"}, &startBuf); err != nil {
				t.Fatalf("daemon start --host %s: %v", tc.flagHost, err)
			}
			var startResp struct {
				Running bool   `json:"running"`
				Started bool   `json:"started"`
				Host    string `json:"host"`
				PID     int    `json:"pid"`
				Port    int    `json:"port"`
			}
			if err := json.Unmarshal(startBuf.Bytes(), &startResp); err != nil {
				t.Fatalf("unmarshal %s start json: %v (%s)", tc.flagHost, err, startBuf.String())
			}
			if !startResp.Running || !startResp.Started || startResp.Host != tc.wantHost || startResp.PID <= 0 || startResp.Port <= 0 {
				t.Fatalf("unexpected %s start resp: %+v", tc.flagHost, startResp)
			}

			var statusBuf bytes.Buffer
			if err := runDaemon([]string{"status", "--host", tc.flagHost, "--data-dir", dataDir, "--json"}, &statusBuf); err != nil {
				t.Fatalf("daemon status --host %s: %v", tc.flagHost, err)
			}
			var rep daemon.StatusReport
			if err := json.Unmarshal(statusBuf.Bytes(), &rep); err != nil || !rep.Running || !rep.Healthy || rep.Host != tc.wantHost {
				t.Fatalf("unexpected %s status: rep=%+v err=%v", tc.flagHost, rep, err)
			}

			var urlBuf bytes.Buffer
			if err := runDaemon([]string{"url", "--host", tc.flagHost, "--data-dir", dataDir, "--swarm", "swm-host", "--json"}, &urlBuf); err != nil {
				t.Fatalf("daemon url --host %s: %v", tc.flagHost, err)
			}
			var urlResp struct {
				URL  string `json:"url"`
				Host string `json:"host"`
			}
			if err := json.Unmarshal(urlBuf.Bytes(), &urlResp); err != nil || urlResp.Host != tc.wantHost || !strings.Contains(urlResp.URL, "&swarm=swm-host") {
				t.Fatalf("unexpected %s url resp: %+v err=%v", tc.flagHost, urlResp, err)
			}

			var stopBuf bytes.Buffer
			if err := runDaemon([]string{"stop", "--host", tc.flagHost, "--data-dir", dataDir, "--json"}, &stopBuf); err != nil {
				t.Fatalf("daemon stop --host %s: %v", tc.flagHost, err)
			}
			var stopResp struct {
				Stopped bool   `json:"stopped"`
				Host    string `json:"host"`
			}
			if err := json.Unmarshal(stopBuf.Bytes(), &stopResp); err != nil || !stopResp.Stopped || stopResp.Host != tc.wantHost {
				t.Fatalf("unexpected %s stop resp: %+v err=%v", tc.flagHost, stopResp, err)
			}
		})
	}
}

func TestRegisterProfileHostAliases(t *testing.T) {
	p := modelprofile.PublicDefault()
	p.HostAliases["custom-ctl-agy"] = harness.HostAntigravity
	// Include invalid entries to verify startup registration skips them safely without panicking.
	p.HostAliases["auto"] = harness.HostAntigravity
	p.HostAliases[harness.HostAntigravity] = harness.HostCodex
	restore := modelprofile.SetActiveForTest(p)
	defer restore()

	registerProfileHostAliases()

	if got := daemon.NormalizeHost("custom-ctl-agy"); got != daemon.HostAntigravity {
		t.Fatalf("daemon.NormalizeHost(custom-ctl-agy) = %q, want %q", got, daemon.HostAntigravity)
	}
	if got := harness.NormalizeHost("custom-ctl-agy"); got != harness.HostAntigravity {
		t.Fatalf("harness.NormalizeHost(custom-ctl-agy) = %q, want %q", got, harness.HostAntigravity)
	}
}
