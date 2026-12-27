package extcompat_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	sdkexthelper "github.com/WillBeebe/nectere/sdk/exthelper"
)

func ndjsonFrameType(line string) string {
	var hdr struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal([]byte(line), &hdr); err != nil {
		return "unknown"
	}
	switch strings.ToLower(strings.TrimSpace(hdr.Type)) {
	case "init", "turn", "shutdown", "ping", "health", "refresh_token", "stop", "exit", "prompt", "wake", "event", "dispatch":
		return strings.ToLower(strings.TrimSpace(hdr.Type))
	default:
		return "unknown"
	}
}

func allowlistOutgoingType(raw string) string {
	switch raw {
	case "":
		return "empty"
	case "init_ack", "pong", "refresh_token_ack", "shutdown_ack", "turn_result", "error":
		return raw
	default:
		return fmt.Sprintf("unexpected(len=%d)", len(raw))
	}
}

func allowlistOutgoingAction(raw string) string {
	switch raw {
	case "":
		return "none"
	case "increase", "decrease", "hold", "approve", "reject", "abstain", "block", "noop", "review", "advisory", "maintain", "throttle", "pause", "resume":
		return raw
	default:
		return fmt.Sprintf("unexpected(len=%d)", len(raw))
	}
}

func sanitizeNDJSONText(s string) string {
	if s == "" {
		return "[stderr bytes=0 lines=0]"
	}
	lines := strings.Count(s, "\n") + 1
	return fmt.Sprintf("[redacted stderr: bytes=%d lines=%d]", len(s), lines)
}

func summarizeOutgoingFrames(frames []sdkexthelper.OutgoingMessage) string {
	parts := make([]string, len(frames))
	for i, f := range frames {
		parts[i] = fmt.Sprintf("[%d:type=%s,ok=%t,action=%s,mcp_calls=%d,err_len=%d]", i, allowlistOutgoingType(f.Type), f.OK, allowlistOutgoingAction(f.Action), f.MCPCalls, len(f.Error))
	}
	return "[" + strings.Join(parts, " ") + "]"
}

func TestRunInteractiveNDJSONRedactsAuthOnFailure(t *testing.T) {
	shPath, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh not available on host")
	}
	const sentinel = "SENTINEL_SECRET_AUTH_TOKEN_9942"
	const bearerToken = "nexexec1." + sentinel
	const sidecarURL = "http://127.0.0.1:41234"
	initLine, err := json.Marshal(sdkexthelper.IncomingMessage{
		ID:   "i1",
		Type: "init",
		ExecAuth: &sdkexthelper.ExecAuthEnvelope{
			Version:    1,
			SidecarURL: sidecarURL,
			ExecToken:  bearerToken,
			SwarmID:    "swm-test",
			MemberName: "pacer",
			Role:       "operator",
			PublicID:   "pub-test",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	writeHelper := func(name, script string) string {
		t.Helper()
		p := t.TempDir() + "/" + name
		content := "#!" + shPath + "\n" + script + "\n"
		if err := writeBytesFile(p, []byte(content), 0o700); err != nil {
			t.Fatal(err)
		}
		return p
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	cases := []struct {
		name   string
		script string
		lines  []string
	}{
		{
			name:   "init_eof",
			script: `exit 1`,
			lines:  []string{string(initLine)},
		},
		{
			name:   "init_invalid_json_reply_and_stderr",
			script: `printf 'err exec_auth={"exec_token":"` + bearerToken + `"} Bearer ` + sentinel + `\n' >&2; printf '{bad-json ` + bearerToken + `\n'`,
			lines:  []string{string(initLine)},
		},
		{
			name:   "init_write_failure_closed_stdin",
			script: `exec <&-; exit 1`,
			lines:  []string{string(initLine), string(initLine)},
		},
		{
			name:   "url_only_stderr",
			script: `printf '` + sidecarURL + `/api/swarms/swm-test\n' >&2; exit 1`,
			lines:  []string{string(initLine)},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bin := writeHelper(tc.name+".sh", tc.script)
			_, stderr, runErr := runInteractiveNDJSON(ctx, bin, tc.lines)
			if runErr == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if !strings.Contains(runErr.Error(), "frame[0] type=init") && !strings.Contains(runErr.Error(), "frame[1] type=init") {
				t.Fatalf("expected frame index/type in error, got: %s", runErr.Error())
			}
			for _, label := range []struct {
				name string
				text string
			}{
				{"error", runErr.Error()},
				{"stderr", stderr},
			} {
				for _, forbidden := range []string{sentinel, bearerToken, "exec_auth", sidecarURL, "127.0.0.1", "41234", "swm-test"} {
					if strings.Contains(label.text, forbidden) {
						t.Fatalf("%s leaked forbidden substring %q: %s", label.name, forbidden, label.text)
					}
				}
			}
		})
	}

	// Valid JSON reply containing unexpected Type/Action equal to sentinel + URL-only stderr
	// must be redacted to allowlisted enums and lengths without leaking arbitrary text.
	t.Run("valid_json_unexpected_type_action_and_url_stderr", func(t *testing.T) {
		respJSON, err := json.Marshal(sdkexthelper.OutgoingMessage{
			ID:     "i1",
			Type:   sentinel,
			OK:     false,
			Action: bearerToken,
			Error:  sidecarURL + " " + sentinel,
		})
		if err != nil {
			t.Fatal(err)
		}
		bin := writeHelper("unexpected.sh", fmt.Sprintf("printf '%%s\\n' %q >&2; printf '%%s\\n' %q", sidecarURL, string(respJSON)))
		frames, stderr, runErr := runInteractiveNDJSON(ctx, bin, []string{string(initLine)})
		if runErr != nil {
			t.Fatalf("expected clean NDJSON read, got err=%v stderr=%s", runErr, stderr)
		}
		summary := summarizeOutgoingFrames(frames)
		if !strings.Contains(summary, "type=unexpected(") || !strings.Contains(summary, "action=unexpected(") {
			t.Fatalf("expected allowlisted unexpected summary, got: %s", summary)
		}
		for _, text := range []string{summary, stderr} {
			for _, forbidden := range []string{sentinel, bearerToken, sidecarURL, "127.0.0.1", "41234"} {
				if strings.Contains(text, forbidden) {
					t.Fatalf("diagnostic leaked %q: %s", forbidden, text)
				}
			}
		}
	})
}
