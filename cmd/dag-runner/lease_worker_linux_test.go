//go:build linux

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/engine"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nectere/v2/internal/nexumledger"
)

func TestOfflineSidecarLeaseWorker(t *testing.T) {
	const childEnv = "NECTERE_TEST_OFFLINE_SIDECAR_CHILD"
	if os.Getenv(childEnv) == "1" {
		// The test binary selected this helper with -test.run. Keep testing
		// flags out of the real sidecar argument parser.
		os.Args = os.Args[:1]
		main()
		return
	}
	if os.Getenv("NECTERE_TEST_LEASE_WORKER") != "1" {
		t.Skip("set NECTERE_TEST_LEASE_WORKER=1 to exercise the Linux sidecar, systemd and bubblewrap")
	}
	workspace, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	const marker = "offline sidecar worker"
	spec := leaseworker.Spec{
		Workspace: workspace, Command: []string{"/bin/echo", marker},
		MemoryBytes: 128 << 20, CPUPercent: 100, TimeoutSeconds: 20,
	}
	raw, err := json.Marshal(map[string]leaseworker.Spec{"probe": spec})
	if err != nil {
		t.Fatal(err)
	}
	profiles := filepath.Join(t.TempDir(), "profiles.json")
	if err := os.WriteFile(profiles, raw, 0600); err != nil {
		t.Fatal(err)
	}

	// Use the test executable as both the sidecar and its transient service
	// helper, exactly as an installed dag-runner dispatches the latter.
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	data := t.TempDir()
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestOfflineSidecarLeaseWorker$")
	cmd.Env = []string{
		childEnv + "=1", "PATH=/usr/bin:/bin", "HOME=" + t.TempDir(),
		"PLUGIN_ROOT=" + t.TempDir(), "PLUGIN_DATA=" + data,
		"ANTIGRAVITY_SIDECAR_WEB_PORT=0", leaseworker.ProfilesEnv + "=" + profiles,
	}
	for _, key := range []string{"XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS"} {
		if value, ok := os.LookupEnv(key); ok {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
	}
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 7 * time.Second
	var logs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &logs, &logs
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	var exitErr error
	go func() { exitErr = cmd.Wait(); close(stopped) }()
	t.Cleanup(func() {
		cancel() // SIGTERM, then forced exit after WaitDelay if needed
		<-stopped
		if t.Failed() {
			t.Logf("sidecar output:\n%s", logs.String())
		}
	})

	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	wait := func() {
		t.Helper()
		select {
		case <-stopped:
			t.Fatalf("sidecar exited unexpectedly: %v", exitErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-tick.C:
		}
	}
	var runtime activeconv.RuntimeInfo
	for {
		raw, err := os.ReadFile(filepath.Join(data, "runtime.json"))
		if err == nil {
			if err := json.Unmarshal(raw, &runtime); err != nil {
				t.Fatal(err)
			}
			break
		}
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		wait()
	}
	if runtime.PID != cmd.Process.Pid || runtime.Port <= 0 || runtime.Token == "" {
		t.Fatal("sidecar did not publish its listener and authentication token")
	}
	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	call := func(method, path string, body []byte, status int) *engine.RunState {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, fmt.Sprintf("http://127.0.0.1:%d%s", runtime.Port, path), bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+runtime.Token)
		req.Header.Set("Content-Type", "application/json")
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != status {
			msg, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
			t.Fatalf("%s %s returned %s: %s", method, path, res.Status, msg)
		}
		var reply struct{ Run *engine.RunState }
		if err := json.NewDecoder(res.Body).Decode(&reply); err != nil || reply.Run == nil {
			t.Fatalf("invalid run response: %v", err)
		}
		return reply.Run
	}
	body, err := json.Marshal(map[string]any{
		"yaml":           "name: offline\nnodes: [{id: local, lease_worker: probe}]",
		"workspace_uris": []string{(&url.URL{Scheme: "file", Path: workspace}).String()},
	})
	if err != nil {
		t.Fatal(err)
	}
	run := call(http.MethodPost, "/api/runs", body, http.StatusAccepted)
	if run.RunID == "" {
		t.Fatal("run response omitted ID")
	}
	for run.Status == engine.RunStatusPending || run.Status == engine.RunStatusRunning {
		wait()
		run = call(http.MethodGet, "/api/runs/"+url.PathEscape(run.RunID), nil, http.StatusOK)
	}
	if run.Status != engine.RunStatusCompleted {
		t.Fatalf("run status=%s error=%q", run.Status, run.Error)
	}
	node := run.Nodes["local"]
	if node == nil || node.Finalized == nil || node.Output != marker+"\n" || node.Outcome != "accepted" || node.ConversationID != "" {
		t.Fatal("sidecar did not return the expected local output and accepted receipt")
	}
	grant := spec.Digest(workspace)
	if node.WorkerGrantDigest != grant {
		t.Fatal("run grant differs from the configured profile")
	}
	if err := nexumledger.VerifyWorkerHandoff(*node.Finalized, grant, node.Output); err != nil {
		t.Fatalf("worker receipt verification: %v", err)
	}
}
