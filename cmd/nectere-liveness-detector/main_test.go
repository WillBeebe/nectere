package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/exthelper"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func TestRunCLIHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := execagents.RunCLI(
		"nectere-liveness-detector",
		execagents.NewLivenessDetectorEngine(),
		[]string{"--help"},
		strings.NewReader(""),
		&stdout,
		&stderr,
	)
	if code != 0 {
		t.Fatalf("expected exit code 0 for --help, got %d (stderr: %s)", code, stderr.String())
	}
	combined := stdout.String() + stderr.String()
	if !strings.Contains(combined, "nectere-liveness-detector") {
		t.Fatalf("expected help output to mention binary name, got %q", combined)
	}
}

func TestRunCLIOneShotHealthy(t *testing.T) {
	req := execagents.TurnRequest{
		Payload: json.RawMessage(`{
			"swarm_id": "swm-test",
			"now_utc": "2026-12-15T07:00:00Z",
			"stall_threshold_seconds": 300,
			"tasks": [
				{"name": "t1", "status": "completed", "updated_at_utc": "2026-12-15T06:59:00Z"}
			]
		}`),
	}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}

	var stdout, stderr bytes.Buffer
	code := execagents.RunCLI(
		"nectere-liveness-detector",
		execagents.NewLivenessDetectorEngine(),
		[]string{"--oneshot"},
		bytes.NewReader(append(raw, '\n')),
		&stdout,
		&stderr,
	)
	if code != 0 {
		t.Fatalf("expected exit code 0, got %d (stderr: %s)", code, stderr.String())
	}

	var resp struct {
		Action  string          `json:"action"`
		Summary string          `json:"summary"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &resp); err != nil {
		t.Fatalf("unmarshal response: %v (raw: %s)", err, stdout.String())
	}
	if resp.Action == "error" || resp.Action == "fail_closed" {
		t.Fatalf("unexpected error action %q: %s", resp.Action, resp.Summary)
	}

	var report execagents.LivenessReport
	if err := json.Unmarshal(resp.Data, &report); err != nil {
		t.Fatalf("unmarshal report: %v (raw: %s)", err, string(resp.Data))
	}
	if !report.Healthy {
		t.Fatalf("expected healthy=true, got false (cycles=%+v stalls=%+v)", report.Cycles, report.Stalls)
	}
	if report.SwarmID != "swm-test" {
		t.Fatalf("expected swarm_id swm-test, got %q", report.SwarmID)
	}
}

func TestRunCLIOneShotCycle(t *testing.T) {
	req := execagents.TurnRequest{
		Payload: json.RawMessage(`{
			"swarm_id": "swm-cycle",
			"now_utc": "2026-12-15T07:00:00Z",
			"explicit_edges": [
				{"from": "task:a", "to": "task:b", "reason": "dep"},
				{"from": "task:b", "to": "task:a", "reason": "dep"}
			]
		}`),
	}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}

	var stdout, stderr bytes.Buffer
	code := execagents.RunCLI(
		"nectere-liveness-detector",
		execagents.NewLivenessDetectorEngine(),
		[]string{"--oneshot"},
		bytes.NewReader(append(raw, '\n')),
		&stdout,
		&stderr,
	)
	if code != 0 {
		t.Fatalf("expected exit code 0, got %d (stderr: %s)", code, stderr.String())
	}

	var resp struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	var report execagents.LivenessReport
	if err := json.Unmarshal(resp.Data, &report); err != nil {
		t.Fatalf("unmarshal report: %v", err)
	}
	if report.Healthy || len(report.Cycles) == 0 {
		t.Fatalf("expected unhealthy report with cycle, got healthy=%v cycles=%+v", report.Healthy, report.Cycles)
	}
}

func TestRunCLIOneShotStall(t *testing.T) {
	req := execagents.TurnRequest{
		Payload: json.RawMessage(`{
			"swarm_id": "swm-stall",
			"now_utc": "2026-12-15T07:10:00Z",
			"stall_threshold_seconds": 60,
			"tasks": [
				{"name": "t1", "status": "in_progress", "assignee": "w1", "updated_at_utc": "2026-12-15T07:00:00Z"}
			]
		}`),
	}
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}

	var stdout, stderr bytes.Buffer
	code := execagents.RunCLI(
		"nectere-liveness-detector",
		execagents.NewLivenessDetectorEngine(),
		[]string{"--oneshot"},
		bytes.NewReader(append(raw, '\n')),
		&stdout,
		&stderr,
	)
	if code != 0 {
		t.Fatalf("expected exit code 0, got %d (stderr: %s)", code, stderr.String())
	}

	var resp struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	var report execagents.LivenessReport
	if err := json.Unmarshal(resp.Data, &report); err != nil {
		t.Fatalf("unmarshal report: %v", err)
	}
	if report.Healthy || len(report.Stalls) == 0 {
		t.Fatalf("expected unhealthy report with stall, got healthy=%v stalls=%+v", report.Healthy, report.Stalls)
	}
}

func TestRunCLIOneShotInvalidJSON(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := execagents.RunCLI(
		"nectere-liveness-detector",
		execagents.NewLivenessDetectorEngine(),
		[]string{"--oneshot"},
		strings.NewReader("{not-valid-json\n"),
		&stdout,
		&stderr,
	)
	if code == 0 {
		t.Fatalf("expected non-zero exit code for invalid JSON, got 0")
	}
}

func TestRunCLINDJSONStream(t *testing.T) {
	ndjson := `{"id":"msg-1","type":"turn","payload":{"swarm_id":"swm-stream","now_utc":"2026-12-15T07:00:00Z"}}` + "\n"

	var stdout, stderr bytes.Buffer
	code := execagents.RunCLI(
		"nectere-liveness-detector",
		execagents.NewLivenessDetectorEngine(),
		nil,
		strings.NewReader(ndjson),
		&stdout,
		&stderr,
	)
	if code != 0 {
		t.Fatalf("expected exit code 0 for NDJSON stream, got %d (stderr: %s)", code, stderr.String())
	}

	var report execagents.LivenessReport
	resp := exthelper.OutgoingMessage{Data: &report}
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &resp); err != nil {
		t.Fatalf("unmarshal NDJSON response: %v (raw: %s)", err, stdout.String())
	}
	if !resp.OK {
		t.Fatalf("expected ok=true, got false (error=%q summary=%q)", resp.Error, resp.Summary)
	}
	if resp.ID != "msg-1" {
		t.Fatalf("expected id msg-1, got %q", resp.ID)
	}
	if resp.Action != "healthy" {
		t.Fatalf("expected action healthy, got %q (summary=%q)", resp.Action, resp.Summary)
	}
	if report.SwarmID != "swm-stream" {
		t.Fatalf("expected data.swarm_id swm-stream, got %q", report.SwarmID)
	}
	if !report.Healthy {
		t.Fatalf("expected data.healthy=true, got false (cycles=%+v stalls=%+v)", report.Cycles, report.Stalls)
	}
}

func TestRunCLIUnknownFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := execagents.RunCLI(
		"nectere-liveness-detector",
		execagents.NewLivenessDetectorEngine(),
		[]string{"--definitely-unknown-flag"},
		strings.NewReader(""),
		&stdout,
		&stderr,
	)
	if code == 0 {
		t.Fatalf("expected non-zero exit code for unknown flag, got 0")
	}
}
