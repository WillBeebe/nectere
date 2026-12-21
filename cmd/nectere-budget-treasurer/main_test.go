package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func runTreasurerCLI(args []string, stdin string) (int, string, string) {
	var outBuf, errBuf bytes.Buffer
	code := execagents.RunCLI(
		"nectere-budget-treasurer",
		execagents.NewBudgetTreasurerEngine(),
		args,
		strings.NewReader(stdin),
		&outBuf,
		&errBuf,
	)
	return code, outBuf.String(), errBuf.String()
}

func decodeReport(t *testing.T, msg execagents.OutgoingMessage) execagents.BudgetTreasurerReport {
	t.Helper()
	raw, err := json.Marshal(msg.Data)
	if err != nil {
		t.Fatalf("marshal report data: %v", err)
	}
	var rep execagents.BudgetTreasurerReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatalf("unmarshal BudgetTreasurerReport: %v (raw=%s)", err, raw)
	}
	return rep
}

func TestCLI_VersionHelpAndFlagErrors(t *testing.T) {
	t.Parallel()

	code, stdout, stderr := runTreasurerCLI([]string{"--version"}, "")
	if code != 0 {
		t.Fatalf("--version exit=%d, want 0; stderr=%q", code, stderr)
	}
	wantVer := "nectere-budget-treasurer " + activeconv.BinaryVersion + "\n"
	if stdout != wantVer || stderr != "" {
		t.Fatalf("--version got stdout=%q stderr=%q, want stdout=%q stderr=\"\"", stdout, stderr, wantVer)
	}

	code, stdout, stderr = runTreasurerCLI([]string{"--help"}, "")
	if code != 0 {
		t.Fatalf("--help exit=%d, want 0; stderr=%q", code, stderr)
	}
	if stdout != "" || !strings.Contains(stderr, "nectere-budget-treasurer") {
		t.Fatalf("--help unexpected output: stdout=%q stderr=%q", stdout, stderr)
	}

	code, stdout, stderr = runTreasurerCLI([]string{"--no-such-flag"}, "")
	if code != 2 {
		t.Fatalf("unknown flag exit=%d, want 2; stderr=%q", code, stderr)
	}
	if stdout != "" || stderr == "" {
		t.Fatalf("unknown flag expected non-empty stderr and empty stdout, got stdout=%q stderr=%q", stdout, stderr)
	}
}

func TestCLI_Oneshot_InitAndTurnFromInputFile(t *testing.T) {
	t.Parallel()

	code, stdout, stderr := runTreasurerCLI([]string{"--oneshot"}, `{"id":"init-1","type":"init"}`)
	if code != 0 {
		t.Fatalf("--oneshot init exit=%d stderr=%q stdout=%q", code, stderr, stdout)
	}
	var initResp execagents.OutgoingMessage
	if err := json.Unmarshal([]byte(stdout), &initResp); err != nil {
		t.Fatalf("decode init response: %v (raw=%q)", err, stdout)
	}
	if !initResp.OK || !initResp.ZeroLLMTokens || initResp.ID != "init-1" || initResp.Agent != "tree-budget-treasurer" {
		t.Fatalf("unexpected init response: %+v", initResp)
	}
	for _, capName := range []string{"tree_budget_monitor", "wtu_accounting", "burn_rate_tte", "child_cap_enforcement", "ttl_check"} {
		if !slices.Contains(initResp.Capabilities, capName) {
			t.Fatalf("missing capability %q in %v", capName, initResp.Capabilities)
		}
	}

	inputPath := filepath.Join(t.TempDir(), "turn.json")
	turnReq := execagents.IncomingMessage{
		ID:      "turn-1",
		Type:    "turn",
		SwarmID: "swm-test-1",
		Payload: json.RawMessage(`{
			"swarm_id": "swm-test-1",
			"now_utc": "2026-12-15T10:00:00Z",
			"budget": {
				"max_tokens": 1000,
				"used_tokens": 820,
				"max_weighted_units": 4000,
				"used_weighted_units": 1640
			},
			"member_usages": [
				{"member_name": "@w-1", "cost_tier": "standard", "tokens": 500},
				{"member_name": "@w-2", "cost_tier": "complex", "tokens": 350}
			],
			"children": [
				{
					"child_swarm_id": "child-b",
					"status": "active",
					"used_tokens": 300,
					"budget": {"baseline_tokens": 100, "optional_cap_tokens": 150}
				},
				{
					"child_swarm_id": "child-a",
					"status": "finished",
					"used_tokens": 999,
					"budget": {"optional_cap_tokens": 100}
				}
			]
		}`),
	}
	rawReq, err := json.Marshal(turnReq)
	if err != nil {
		t.Fatalf("marshal turn request: %v", err)
	}
	if err := os.WriteFile(inputPath, rawReq, 0o600); err != nil {
		t.Fatalf("write input file: %v", err)
	}

	code, stdout, stderr = runTreasurerCLI([]string{"--oneshot", "--input", inputPath}, "")
	if code != 0 {
		t.Fatalf("--oneshot --input exit=%d stderr=%q stdout=%q", code, stderr, stdout)
	}
	var turnResp execagents.OutgoingMessage
	if err := json.Unmarshal([]byte(stdout), &turnResp); err != nil {
		t.Fatalf("decode turn response: %v (raw=%q)", err, stdout)
	}
	if !turnResp.OK || !turnResp.ZeroLLMTokens || turnResp.ID != "turn-1" || turnResp.Action != "warn_80" {
		t.Fatalf("unexpected turn response: %+v", turnResp)
	}
	rep := decodeReport(t, turnResp)
	if rep.SwarmID != "swm-test-1" || rep.Status != "warn_80" || !rep.NewlyCrossedWarn {
		t.Fatalf("unexpected report status: %+v", rep)
	}
	// member_usages sum: 500 + 350 = 850 tokens (85%), WTU: 500*2 + 350*4 = 2400 (60%).
	if rep.EffectiveUsedTokens != 850 || rep.EffectiveUsedWTU != 2400 || rep.EffectiveUtilizationPct != 85.0 {
		t.Fatalf("unexpected usage metrics: %+v", rep)
	}
	if len(rep.ChildReports) != 1 || rep.ChildReports[0].ChildSwarmID != "child-b" || !rep.ChildReports[0].Exceeded || rep.ChildReports[0].DeltaTokens != 200 {
		t.Fatalf("unexpected child reports: %+v", rep.ChildReports)
	}
}

func TestCLI_Oneshot_ErrorPaths(t *testing.T) {
	t.Parallel()

	missing := filepath.Join(t.TempDir(), "does-not-exist.json")
	code, stdout, stderr := runTreasurerCLI([]string{"--oneshot", "--input", missing}, "")
	if code != 1 || stdout != "" || !strings.Contains(stderr, "read input") {
		t.Fatalf("missing input expected exit=1 stderr containing 'read input', got code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	code, stdout, _ = runTreasurerCLI([]string{"--oneshot"}, "{not-json")
	if code != 1 {
		t.Fatalf("malformed json exit=%d, want 1; stdout=%q", code, stdout)
	}
	var badResp execagents.OutgoingMessage
	if err := json.Unmarshal([]byte(stdout), &badResp); err != nil {
		t.Fatalf("decode error response: %v (raw=%q)", err, stdout)
	}
	if badResp.OK || badResp.Error == "" {
		t.Fatalf("expected OK=false with error, got %+v", badResp)
	}

	code, stdout, _ = runTreasurerCLI([]string{"--oneshot"}, `{"id":"bad-ts","type":"turn","payload":{"now_utc":"not-a-timestamp"}}`)
	if code != 1 {
		t.Fatalf("invalid now_utc exit=%d, want 1; stdout=%q", code, stdout)
	}
	var tsResp execagents.OutgoingMessage
	if err := json.Unmarshal([]byte(stdout), &tsResp); err != nil {
		t.Fatalf("decode invalid now_utc response: %v (raw=%q)", err, stdout)
	}
	if tsResp.OK || tsResp.Action != "error" || !strings.Contains(tsResp.Error, "invalid now_utc") {
		t.Fatalf("unexpected invalid now_utc response: %+v", tsResp)
	}
}

func TestCLI_NDJSON_MultiTurnBurnRateAndShutdown(t *testing.T) {
	t.Parallel()

	ndjson := strings.Join([]string{
		`{"id":"m0","type":"init"}`,
		`{"id":"m1","type":"turn","swarm_id":"swm-stream","payload":{"now_utc":"2026-12-15T12:00:00Z","budget":{"max_tokens":1000,"used_tokens":400,"max_weighted_units":1000,"used_weighted_units":400}}}`,
		`{"id":"m2","type":"turn","swarm_id":"swm-stream","payload":{"now_utc":"2026-12-15T12:02:00Z","budget":{"max_tokens":1000,"used_tokens":850,"max_weighted_units":1000,"used_weighted_units":850}}}`,
		`{"id":"m3","type":"turn","swarm_id":"swm-stream","payload":{"now_utc":"2026-12-15T12:03:00Z","budget":{"max_tokens":1000,"used_tokens":960,"max_weighted_units":1000,"used_weighted_units":960}}}`,
		`{"id":"m4","type":"shutdown"}`,
	}, "\n") + "\n"

	code, stdout, stderr := runTreasurerCLI(nil, ndjson)
	if code != 0 {
		t.Fatalf("ndjson stream exit=%d, want 0; stderr=%q stdout=%q", code, stderr, stdout)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 5 {
		t.Fatalf("got %d output lines, want 5:\n%s", len(lines), stdout)
	}

	var msgs []execagents.OutgoingMessage
	for i, line := range lines {
		var m execagents.OutgoingMessage
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("decode line %d: %v (line=%q)", i, err, line)
		}
		if !m.OK || !m.ZeroLLMTokens {
			t.Fatalf("line %d expected OK=true ZeroLLMTokens=true: %+v", i, m)
		}
		msgs = append(msgs, m)
	}

	if msgs[0].Type != "init_ack" || msgs[4].Type != "shutdown_ack" {
		t.Fatalf("unexpected lifecycle types: first=%q last=%q", msgs[0].Type, msgs[4].Type)
	}

	r1 := decodeReport(t, msgs[1])
	r2 := decodeReport(t, msgs[2])
	r3 := decodeReport(t, msgs[3])

	if r1.Status != "ok" || r1.TokensPerMinute != 0 {
		t.Fatalf("turn 1 unexpected report: %+v", r1)
	}
	// +450 tokens in 2.0 minutes = 225.0 tokens/min; remaining 150 tokens -> 40s TTE.
	if r2.Status != "warn_80" || !r2.NewlyCrossedWarn || r2.TokensPerMinute != 225.0 || r2.EstimatedTTESeconds != 40 {
		t.Fatalf("turn 2 unexpected report: %+v", r2)
	}
	// Warned80 was recorded in engine history on turn 2, so turn 3 must not re-trigger NewlyCrossedWarn.
	if r3.Status != "critical_95" || r3.NewlyCrossedWarn || r3.TokensPerMinute != 110.0 {
		t.Fatalf("turn 3 unexpected report: %+v", r3)
	}
}

func TestCLI_ParallelExecutionRaceFree(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		payload    string
		wantAction string
	}{
		{
			name:       "deadline_exceeded",
			payload:    `{"swarm_id":"s-dl","now_utc":"2026-12-15T12:00:00Z","budget":{"max_tokens":1000,"used_tokens":100,"deadline_at_utc":"2026-12-15T11:59:00Z"}}`,
			wantAction: "deadline_exceeded",
		},
		{
			name:       "exceeded",
			payload:    `{"swarm_id":"s-ex","now_utc":"2026-12-15T12:00:00Z","budget":{"max_tokens":1000,"used_tokens":1000}}`,
			wantAction: "exceeded",
		},
		{
			name:       "idle_expired",
			payload:    `{"swarm_id":"s-id","now_utc":"2026-12-15T12:05:00Z","budget":{"max_tokens":1000,"used_tokens":100,"idle_ttl_seconds":60,"last_activity_at_utc":"2026-12-15T12:00:00Z"}}`,
			wantAction: "idle_expired",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := `{"id":"p-1","type":"turn","payload":` + tc.payload + `}`
			code, stdout, stderr := runTreasurerCLI([]string{"--oneshot"}, req)
			if code != 0 {
				t.Fatalf("exit=%d stderr=%q stdout=%q", code, stderr, stdout)
			}
			var resp execagents.OutgoingMessage
			if err := json.Unmarshal([]byte(stdout), &resp); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if !resp.OK || resp.Action != tc.wantAction {
				t.Fatalf("got OK=%v Action=%q, want OK=true Action=%q", resp.OK, resp.Action, tc.wantAction)
			}
		})
	}
}
