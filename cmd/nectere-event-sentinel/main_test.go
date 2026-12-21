package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func TestMainSubprocess(t *testing.T) {
	if os.Getenv("GO_WANT_HELPER_PROCESS") == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append([]string{"nectere-event-sentinel"}, os.Args[i+1:]...)
				break
			}
		}
		main()
		return
	}

	t.Run("help_flag", func(t *testing.T) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestMainSubprocess$", "--", "--help")
		cmd.Env = append(os.Environ(), "GO_WANT_HELPER_PROCESS=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("expected exit 0 for --help, got %v: %s", err, out)
		}
	})

	t.Run("invalid_flag", func(t *testing.T) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestMainSubprocess$", "--", "--definitely-unknown-flag")
		cmd.Env = append(os.Environ(), "GO_WANT_HELPER_PROCESS=1")
		if err := cmd.Run(); err == nil {
			t.Fatal("expected non-zero exit for unknown flag")
		}
	})

	t.Run("stdio_turn_healthy", func(t *testing.T) {
		req := map[string]any{
			"type": "turn",
			"id":   "t1",
			"payload": map[string]any{
				"swarm_id": "swm-test",
				"now_utc":  "2026-12-15T07:00:00Z",
				"health": map[string]any{
					"status": "ok",
				},
			},
		}
		raw, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}

		cmd := exec.Command(os.Args[0], "-test.run=^TestMainSubprocess$", "--")
		cmd.Env = append(os.Environ(), "GO_WANT_HELPER_PROCESS=1")
		cmd.Stdin = bytes.NewReader(append(raw, '\n'))
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("main() failed: %v, stderr=%s", err, stderr.String())
		}
		if !strings.Contains(stdout.String(), `"id":"t1"`) {
			t.Fatalf("unexpected stdout: %s", stdout.String())
		}
	})
}

func TestRunCLI_HealthyAndHazards(t *testing.T) {
	t.Run("healthy", func(t *testing.T) {
		in := `{"type":"turn","id":"h1","payload":{"swarm_id":"s1","now_utc":"2026-12-15T07:00:00Z","health":{"status":"ok"}}}` + "\n"
		var stdout, stderr bytes.Buffer
		code := execagents.RunCLI("nectere-event-sentinel", execagents.NewEventSentinelEngine(), nil, strings.NewReader(in), &stdout, &stderr)
		if code != 0 {
			t.Fatalf("expected exit 0, got %d (stderr=%s)", code, stderr.String())
		}
		if !strings.Contains(stdout.String(), `"healthy":true`) {
			t.Fatalf("expected healthy=true in output: %s", stdout.String())
		}
	})

	t.Run("degraded_health_and_restarts", func(t *testing.T) {
		in := `{"type":"turn","id":"h2","payload":{"swarm_id":"s2","now_utc":"2026-12-15T07:00:00Z","health":{"status":"degraded"},"signals":{"restart_count":5}}}` + "\n"
		var stdout, stderr bytes.Buffer
		code := execagents.RunCLI("nectere-event-sentinel", execagents.NewEventSentinelEngine(), nil, strings.NewReader(in), &stdout, &stderr)
		if code != 0 {
			t.Fatalf("expected exit 0, got %d (stderr=%s)", code, stderr.String())
		}
		out := stdout.String()
		if !strings.Contains(out, `"healthy":false`) {
			t.Fatalf("expected healthy=false in output: %s", out)
		}
	})

	t.Run("invalid_now_utc", func(t *testing.T) {
		in := `{"type":"turn","id":"bad1","payload":{"swarm_id":"s3","now_utc":"not-a-timestamp"}}` + "\n"
		var stdout, stderr bytes.Buffer
		_ = execagents.RunCLI("nectere-event-sentinel", execagents.NewEventSentinelEngine(), nil, strings.NewReader(in), &stdout, &stderr)
		if !strings.Contains(stdout.String(), "invalid now_utc") {
			t.Fatalf("expected invalid now_utc error in output: %s", stdout.String())
		}
	})
}

func TestRunCLI_Concurrent(t *testing.T) {
	engine := execagents.NewEventSentinelEngine()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			in := `{"type":"turn","id":"c1","payload":{"swarm_id":"s-conc","now_utc":"2026-12-15T07:00:00Z","health":{"status":"ok"}}}` + "\n"
			var stdout, stderr bytes.Buffer
			code := execagents.RunCLI("nectere-event-sentinel", engine, nil, strings.NewReader(in), &stdout, &stderr)
			if code != 0 {
				t.Errorf("concurrent RunCLI returned %d: %s", code, stderr.String())
			}
		}()
	}
	wg.Wait()
}
