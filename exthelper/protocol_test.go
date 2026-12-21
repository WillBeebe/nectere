package exthelper_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/exthelper"
)

type echo struct{}

func (echo) Name() string           { return "echo" }
func (echo) Capabilities() []string { return []string{"echo"} }
func (echo) HandleTurn(_ context.Context, _ exthelper.SidecarClient, auth exthelper.ExecAuthEnvelope, req exthelper.TurnRequest) (exthelper.TurnResponse, error) {
	if auth.ExecToken != "new" {
		return exthelper.TurnResponse{}, errors.New("refresh missing")
	}
	var payload struct{ Message string }
	err := req.DecodePayload(&payload)
	return exthelper.TurnResponse{Summary: payload.Message}, err
}

func TestPublicRunner(t *testing.T) {
	input := strings.Join([]string{
		`{"id":"1","type":"ping"}`,
		`{"id":"2","type":"init","exec_auth":{"sidecar_url":"http://127.0.0.1:8080","swarm_id":"s","public_id":"p","member_name":"m","role":"operator","exec_token":"old"}}`,
		`malformed`,
		`{"id":"3","type":"refresh_token","exec_token":"new"}`,
		`{"id":"4","type":"wake","payload":{"message":"hello"}}`,
		`{"id":"5","type":"shutdown"}`,
		`{"id":"6","type":"ping"}`,
	}, "\n")
	var out bytes.Buffer
	if err := exthelper.NewRunner(echo{}).WithGetenv(func(string) string { return "" }).Serve(t.Context(), strings.NewReader(input), &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	want := []string{"pong", "init_ack", "error", "refresh_token_ack", "turn_result", "shutdown_ack"}
	if len(lines) != len(want) {
		t.Fatalf("got %d frames, want %d", len(lines), len(want))
	}
	for i, line := range lines {
		var frame exthelper.OutgoingMessage
		if err := json.Unmarshal([]byte(line), &frame); err != nil || frame.Type != want[i] || frame.OK != (i != 2) || !frame.ZeroLLMTokens {
			t.Fatalf("frame %d: %v %s", i, err, line)
		}
		if i == 4 && (frame.ID != "4" || frame.Summary != "hello") {
			t.Fatalf("unexpected turn response %s", line)
		}
	}
}

func TestSubprocessEnv(t *testing.T) {
	in := []string{"PATH=/bin", "NECTERE_EXEC_AUTH_ENVELOPE=x", "nectere_exec_token=y", "ANTIGRAVITY_CSRF_TOKEN=z"}
	if got := exthelper.SubprocessEnv(in); !slices.Equal(got, []string{"PATH=/bin"}) {
		t.Fatalf("unexpected child environment %q", got)
	}
}
