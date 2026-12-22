package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func runBrokerCLI(args []string, stdin string) (int, string, string) {
	var out, errBuf bytes.Buffer
	code := execagents.RunCLI(
		"nectere-mesh-broker",
		execagents.NewMeshBrokerEngine(),
		args,
		strings.NewReader(stdin),
		&out,
		&errBuf,
	)
	return code, out.String(), errBuf.String()
}

func decodeTurnDecision(t *testing.T, raw string) (execagents.OutgoingMessage, execagents.MeshPlacementDecision) {
	t.Helper()
	var msg execagents.OutgoingMessage
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		t.Fatalf("unmarshal outgoing message: %v (raw=%q)", err, raw)
	}
	b, err := json.Marshal(msg.Data)
	if err != nil {
		t.Fatalf("marshal msg.Data: %v", err)
	}
	var dec execagents.MeshPlacementDecision
	if err := json.Unmarshal(b, &dec); err != nil {
		t.Fatalf("unmarshal MeshPlacementDecision: %v (data=%s)", err, string(b))
	}
	return msg, dec
}

func TestCLI_Flags(t *testing.T) {
	t.Parallel()

	t.Run("version", func(t *testing.T) {
		t.Parallel()
		code, out, errOut := runBrokerCLI([]string{"--version"}, "")
		if code != 0 {
			t.Fatalf("--version exit=%d stderr=%q", code, errOut)
		}
		want := "nectere-mesh-broker " + activeconv.BinaryVersion + "\n"
		if out != want {
			t.Fatalf("--version stdout=%q, want %q", out, want)
		}
	})

	t.Run("help", func(t *testing.T) {
		t.Parallel()
		code, _, _ := runBrokerCLI([]string{"--help"}, "")
		if code != 0 {
			t.Fatalf("--help exit=%d, want 0", code)
		}
	})

	t.Run("invalid_flag", func(t *testing.T) {
		t.Parallel()
		code, _, _ := runBrokerCLI([]string{"--no-such-flag"}, "")
		if code != 2 {
			t.Fatalf("invalid flag exit=%d, want 2", code)
		}
	})
}

func TestCLI_OneshotInitAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("init", func(t *testing.T) {
		t.Parallel()
		code, out, errOut := runBrokerCLI([]string{"--oneshot"}, `{"id":"init-1","type":"init"}`)
		if code != 0 {
			t.Fatalf("oneshot init exit=%d stderr=%q stdout=%q", code, errOut, out)
		}
		var resp execagents.OutgoingMessage
		if err := json.Unmarshal([]byte(out), &resp); err != nil {
			t.Fatalf("decode init_ack: %v (raw=%q)", err, out)
		}
		if !resp.OK || !resp.ZeroLLMTokens || resp.ID != "init-1" || resp.Type != "init_ack" {
			t.Fatalf("unexpected init_ack: %+v", resp)
		}
		if resp.ProtocolVersion != execagents.ProtocolVersion {
			t.Fatalf("protocol_version=%d, want %d", resp.ProtocolVersion, execagents.ProtocolVersion)
		}
		if !slices.Contains(resp.Capabilities, "peer_placement_scoring") {
			t.Fatalf("missing peer_placement_scoring capability: %v", resp.Capabilities)
		}
	})

	t.Run("missing_input_file", func(t *testing.T) {
		t.Parallel()
		missing := filepath.Join(t.TempDir(), "does-not-exist.json")
		code, _, errOut := runBrokerCLI([]string{"--oneshot", "--input", missing}, "")
		if code != 1 || !strings.Contains(errOut, "read input") {
			t.Fatalf("missing input exit=%d stderr=%q, want exit=1 with read input", code, errOut)
		}
	})

	t.Run("invalid_json", func(t *testing.T) {
		t.Parallel()
		code, out, _ := runBrokerCLI([]string{"--oneshot"}, "{not-json")
		if code != 1 {
			t.Fatalf("invalid json exit=%d, want 1", code)
		}
		var resp execagents.OutgoingMessage
		if err := json.Unmarshal([]byte(out), &resp); err != nil {
			t.Fatalf("decode error response: %v (raw=%q)", err, out)
		}
		if resp.OK || resp.Error == "" {
			t.Fatalf("expected error response, got %+v", resp)
		}
	})

	t.Run("invalid_now_utc", func(t *testing.T) {
		t.Parallel()
		req := `{"id":"t-bad-now","type":"turn","payload":{"now_utc":"not-rfc3339"}}`
		code, out, _ := runBrokerCLI([]string{"--oneshot"}, req)
		if code != 1 {
			t.Fatalf("invalid now_utc exit=%d, want 1", code)
		}
		var resp execagents.OutgoingMessage
		if err := json.Unmarshal([]byte(out), &resp); err != nil {
			t.Fatalf("decode response: %v (raw=%q)", err, out)
		}
		if resp.OK || resp.Action != "error" {
			t.Fatalf("expected Action=error and OK=false, got %+v", resp)
		}
	})
}

func TestCLI_OneshotPlacementScoring(t *testing.T) {
	t.Parallel()

	t.Run("filters_and_tiebreak_from_input_file", func(t *testing.T) {
		t.Parallel()
		payload := execagents.MeshBrokerInput{
			NowUTC:          "2026-12-15T07:00:00Z",
			PlacementPolicy: execagents.PlacementPolicyMeshOnly,
			TargetBucket:    "pro",
			Peers: []execagents.MeshPeerSnapshot{
				{
					PeerNum:        "peer-v1",
					ProtoVersion:   1,
					HelloVerified:  true,
					FreeSlots:      4,
					BucketQuotaPct: map[string]int{"pro": 80},
					UpdatedAtUTC:   "2026-12-15T06:59:45Z",
				},
				{
					PeerNum:        "peer-unverified",
					ProtoVersion:   2,
					HelloVerified:  false,
					FreeSlots:      4,
					BucketQuotaPct: map[string]int{"pro": 80},
					UpdatedAtUTC:   "2026-12-15T06:59:45Z",
				},
				{
					PeerNum:        "peer-stale",
					ProtoVersion:   2,
					HelloVerified:  true,
					FreeSlots:      4,
					BucketQuotaPct: map[string]int{"pro": 80},
					UpdatedAtUTC:   "2026-12-15T06:58:00Z", // 120s > 90s
				},
				{
					PeerNum:        "peer-low-quota",
					ProtoVersion:   2,
					HelloVerified:  true,
					FreeSlots:      4,
					BucketQuotaPct: map[string]int{"pro": 2}, // <= 2%
					UpdatedAtUTC:   "2026-12-15T06:59:45Z",
				},
				{
					PeerNum:        "peer-b",
					ProtoVersion:   2,
					HelloVerified:  true,
					FreeSlots:      4,
					BucketQuotaPct: map[string]int{"pro": 50},
					UpdatedAtUTC:   "2026-12-15T06:59:45Z",
				},
				{
					PeerNum:        "peer-a",
					ProtoVersion:   2,
					HelloVerified:  true,
					FreeSlots:      4,
					BucketQuotaPct: map[string]int{"pro": 50},
					UpdatedAtUTC:   "2026-12-15T06:59:45Z",
				},
			},
		}
		reqBytes, err := json.Marshal(execagents.IncomingMessage{
			ID:      "turn-score",
			Type:    "turn",
			Payload: mustMarshalJSON(t, payload),
		})
		if err != nil {
			t.Fatal(err)
		}
		inFile := filepath.Join(t.TempDir(), "turn.json")
		if err := os.WriteFile(inFile, reqBytes, 0o600); err != nil {
			t.Fatal(err)
		}

		code, out, errOut := runBrokerCLI([]string{"--oneshot", "--input", inFile}, "")
		if code != 0 {
			t.Fatalf("oneshot --input exit=%d stderr=%q stdout=%q", code, errOut, out)
		}
		msg, dec := decodeTurnDecision(t, out)
		if !msg.OK || msg.Action != "select_peer" {
			t.Fatalf("unexpected msg: %+v", msg)
		}
		if dec.SelectedPeer != "peer-a" || dec.Transport != "comlink" || dec.EligibleCount != 2 || dec.EvaluatedCount != 6 {
			t.Fatalf("unexpected decision: %+v", dec)
		}
		if len(dec.RejectedPeers) != 4 {
			t.Fatalf("expected 4 rejected peers, got %+v", dec.RejectedPeers)
		}
	})

	t.Run("fail_closed_local_fallback", func(t *testing.T) {
		t.Parallel()
		payload := execagents.MeshBrokerInput{
			NowUTC:          "2026-12-15T07:00:00Z",
			PlacementPolicy: execagents.PlacementPolicyAutoResource,
			Peers: []execagents.MeshPeerSnapshot{
				{
					PeerNum:       "peer-stale",
					ProtoVersion:  2,
					HelloVerified: true,
					FreeSlots:     2,
					UpdatedAtUTC:  "2026-12-15T06:50:00Z",
				},
			},
		}
		reqBytes, err := json.Marshal(execagents.IncomingMessage{
			ID:      "turn-fallback",
			Type:    "turn",
			Payload: mustMarshalJSON(t, payload),
		})
		if err != nil {
			t.Fatal(err)
		}
		code, out, errOut := runBrokerCLI([]string{"--oneshot"}, string(reqBytes))
		if code != 0 {
			t.Fatalf("fallback exit=%d stderr=%q stdout=%q", code, errOut, out)
		}
		msg, dec := decodeTurnDecision(t, out)
		if !msg.OK || msg.Action != "fallback_local" {
			t.Fatalf("unexpected msg: %+v", msg)
		}
		if !dec.FallbackLocal || dec.Transport != "local" || dec.Reason != "all_peers_filtered_fail_closed" {
			t.Fatalf("unexpected fallback decision: %+v", dec)
		}
	})

	t.Run("mesh_only_fail_closed", func(t *testing.T) {
		t.Parallel()
		payload := execagents.MeshBrokerInput{
			NowUTC:          "2026-12-15T07:00:00Z",
			PlacementPolicy: execagents.PlacementPolicyMeshOnly,
		}
		reqBytes, err := json.Marshal(execagents.IncomingMessage{
			ID:      "turn-mesh-only",
			Type:    "turn",
			Payload: mustMarshalJSON(t, payload),
		})
		if err != nil {
			t.Fatal(err)
		}
		code, out, errOut := runBrokerCLI([]string{"--oneshot"}, string(reqBytes))
		if code != 0 {
			t.Fatalf("mesh_only exit=%d stderr=%q stdout=%q", code, errOut, out)
		}
		msg, dec := decodeTurnDecision(t, out)
		if !msg.OK || msg.Action != "fail_closed" {
			t.Fatalf("unexpected msg: %+v", msg)
		}
		if dec.Transport != "none" || dec.FailClosedError == "" {
			t.Fatalf("unexpected mesh_only fail_closed decision: %+v", dec)
		}
	})
}

func TestCLI_NDJSONStreamLoop(t *testing.T) {
	t.Parallel()

	stream := strings.Join([]string{
		`{"id":"1","type":"init"}`,
		`{"id":"2","type":"turn","payload":{"now_utc":"2026-12-15T07:00:00Z","placement_policy":"local_only","local":{"peer_num":"local-1","free_slots":2}}}`,
		`{"id":"3","type":"shutdown"}`,
	}, "\n") + "\n"

	code, out, errOut := runBrokerCLI(nil, stream)
	if code != 0 {
		t.Fatalf("ndjson stream exit=%d stderr=%q stdout=%q", code, errOut, out)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 NDJSON response lines, got %d: %q", len(lines), out)
	}

	var initAck, shutdownAck execagents.OutgoingMessage
	if err := json.Unmarshal([]byte(lines[0]), &initAck); err != nil {
		t.Fatalf("decode line 0: %v", err)
	}
	if !initAck.OK || initAck.Type != "init_ack" || initAck.ID != "1" {
		t.Fatalf("unexpected init_ack: %+v", initAck)
	}

	turnMsg, dec := decodeTurnDecision(t, lines[1])
	if !turnMsg.OK || turnMsg.Type != "turn_result" || turnMsg.ID != "2" || turnMsg.Action != "fallback_local" {
		t.Fatalf("unexpected turn_result: %+v", turnMsg)
	}
	if !dec.SelectedIsLocal || dec.SelectedPeer != "local-1" || dec.Transport != "local" {
		t.Fatalf("unexpected local decision: %+v", dec)
	}

	if err := json.Unmarshal([]byte(lines[2]), &shutdownAck); err != nil {
		t.Fatalf("decode line 2: %v", err)
	}
	if !shutdownAck.OK || shutdownAck.Type != "shutdown_ack" || shutdownAck.ID != "3" {
		t.Fatalf("unexpected shutdown_ack: %+v", shutdownAck)
	}
}

func TestMainSubprocess(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		args     []string
		stdin    string
		wantCode int
		wantOut  string
	}{
		{
			name:     "version",
			args:     []string{"--version"},
			wantCode: 0,
			wantOut:  "nectere-mesh-broker " + activeconv.BinaryVersion + "\n",
		},
		{
			name:     "oneshot_init",
			args:     []string{"--oneshot"},
			stdin:    `{"id":"sub-1","type":"init"}`,
			wantCode: 0,
			wantOut:  `"type":"init_ack"`,
		},
		{
			name:     "invalid_flag",
			args:     []string{"--bogus-flag"},
			wantCode: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cmdArgs := append([]string{"-test.run=^TestMainHelperProcess$", "--"}, tc.args...)
			cmd := exec.Command(os.Args[0], cmdArgs...)
			cmd.Env = append(os.Environ(), "GO_WANT_MAIN_HELPER=1")
			cmd.Stdin = strings.NewReader(tc.stdin)
			var stdout, stderr bytes.Buffer
			cmd.Stdout = &stdout
			cmd.Stderr = &stderr

			err := cmd.Run()
			gotCode := 0
			if err != nil {
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) {
					t.Fatalf("run subprocess: %v (stderr=%q)", err, stderr.String())
				}
				gotCode = exitErr.ExitCode()
			}
			if gotCode != tc.wantCode {
				t.Fatalf("exit=%d, want %d (stdout=%q stderr=%q)", gotCode, tc.wantCode, stdout.String(), stderr.String())
			}
			if tc.wantOut != "" && !strings.Contains(stdout.String(), tc.wantOut) {
				t.Fatalf("stdout=%q, want substring %q", stdout.String(), tc.wantOut)
			}
		})
	}
}

func TestMainHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_MAIN_HELPER") != "1" {
		return
	}
	idx := slices.Index(os.Args, "--")
	if idx >= 0 {
		os.Args = append([]string{os.Args[0]}, os.Args[idx+1:]...)
	} else {
		os.Args = os.Args[:1]
	}
	main()
}

func mustMarshalJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
