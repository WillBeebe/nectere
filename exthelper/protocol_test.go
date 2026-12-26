package exthelper_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	sdkexthelper "github.com/WillBeebe/nectere/sdk/exthelper"
	"github.com/WillBeebe/nectere/v2/exthelper"
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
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

type versionedEcho struct{ echo }

func (versionedEcho) HelperVersion() string { return "9.8.7" }

func TestShimTypeIdentityAndHostVersionSeparation(t *testing.T) {
	// Concrete type identity across exthelper, activeconv, and sdk/exthelper.
	if reflect.TypeFor[exthelper.ExecAuthEnvelope]() != reflect.TypeFor[sdkexthelper.ExecAuthEnvelope]() ||
		reflect.TypeFor[activeconv.ExecAuthEnvelope]() != reflect.TypeFor[sdkexthelper.ExecAuthEnvelope]() ||
		reflect.TypeFor[exthelper.TurnRequest]() != reflect.TypeFor[sdkexthelper.TurnRequest]() ||
		reflect.TypeFor[exthelper.TurnResponse]() != reflect.TypeFor[sdkexthelper.TurnResponse]() ||
		reflect.TypeFor[exthelper.IncomingMessage]() != reflect.TypeFor[sdkexthelper.IncomingMessage]() ||
		reflect.TypeFor[exthelper.OutgoingMessage]() != reflect.TypeFor[sdkexthelper.OutgoingMessage]() ||
		reflect.TypeFor[exthelper.Runner]() != reflect.TypeFor[sdkexthelper.Runner]() ||
		reflect.TypeFor[exthelper.HTTPClient]() != reflect.TypeFor[sdkexthelper.HTTPClient]() ||
		reflect.TypeFor[exthelper.MCPContentBlock]() != reflect.TypeFor[sdkexthelper.MCPContentBlock]() ||
		reflect.TypeFor[exthelper.MCPCallResult]() != reflect.TypeFor[sdkexthelper.MCPCallResult]() {
		t.Fatal("forwarding shim broke concrete type identity with sdk/exthelper")
	}

	var sdkEng sdkexthelper.Engine = echo{}
	var legacyEng exthelper.Engine = sdkEng
	if legacyEng.Name() != "echo" {
		t.Fatalf("unexpected Engine Name: %q", legacyEng.Name())
	}

	// Host RunCLI preserves activeconv.BinaryVersion for --version while
	// reporting sdk_version and host_version distinctly in --version-json.
	var out, errBuf bytes.Buffer
	if code := exthelper.RunCLI("nectere-echo", echo{}, []string{"--version"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("--version exit %d: %s", code, errBuf.String())
	}
	if got := strings.TrimSpace(out.String()); got != "nectere-echo "+activeconv.BinaryVersion {
		t.Fatalf("--version = %q, want %q", got, "nectere-echo "+activeconv.BinaryVersion)
	}

	out.Reset()
	if code := exthelper.RunCLI("nectere-echo", echo{}, []string{"--version-json"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("--version-json exit %d: %s", code, errBuf.String())
	}
	var vi sdkexthelper.VersionInfo
	if err := json.Unmarshal(out.Bytes(), &vi); err != nil {
		t.Fatalf("decode --version-json: %v", err)
	}
	if vi.HostVersion != activeconv.BinaryVersion || vi.SDKVersion != sdkexthelper.EffectiveSDKVersion() || vi.HelperVersion != "" {
		t.Fatalf("expected separate host (%q) and sdk (%q) versions, got %+v", activeconv.BinaryVersion, sdkexthelper.EffectiveSDKVersion(), vi)
	}

	// VersionedEngine reports its own HelperVersion distinctly from SDK and host versions.
	out.Reset()
	if code := exthelper.RunCLI("nectere-echo", versionedEcho{}, []string{"--version"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("versioned --version exit %d: %s", code, errBuf.String())
	}
	if got := strings.TrimSpace(out.String()); got != "nectere-echo 9.8.7" {
		t.Fatalf("versioned --version = %q, want %q", got, "nectere-echo 9.8.7")
	}
	out.Reset()
	if code := exthelper.RunCLI("nectere-echo", versionedEcho{}, []string{"--version-json"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("versioned --version-json exit %d: %s", code, errBuf.String())
	}
	vi = sdkexthelper.VersionInfo{}
	if err := json.Unmarshal(out.Bytes(), &vi); err != nil {
		t.Fatalf("decode versioned --version-json: %v", err)
	}
	if vi.HelperVersion != "9.8.7" || vi.HostVersion != activeconv.BinaryVersion || vi.SDKVersion != sdkexthelper.EffectiveSDKVersion() {
		t.Fatalf("expected distinct helper/host/sdk versions, got %+v", vi)
	}

	// Envelope round-trip across activeconv and exthelper without type conversion.
	orig := exthelper.ExecAuthEnvelope{
		SidecarURL: "http://127.0.0.1:18765/",
		ExecToken:  "tok-abc",
		SwarmID:    "swm-1",
		MemberName: "m-1",
		Role:       "verifier",
		PublicID:   "pub-1",
	}
	encoded, err := activeconv.MarshalExecAuthEnvelope(orig)
	if err != nil {
		t.Fatalf("MarshalExecAuthEnvelope: %v", err)
	}
	parsed, err := activeconv.ParseExecAuthEnvelope([]byte(encoded))
	if err != nil {
		t.Fatalf("ParseExecAuthEnvelope: %v", err)
	}
	if parsed.SidecarURL != "http://127.0.0.1:18765" || parsed.ConversationID != "exec:swm-1:m-1" {
		t.Fatalf("unexpected parsed envelope: %+v", parsed)
	}

	// Error identity preserved across shim boundary.
	_, err = exthelper.NewHTTPClient(exthelper.ExecAuthEnvelope{
		SidecarURL: "https://remote.example.com",
		ExecToken:  "tok",
		SwarmID:    "s",
		MemberName: "m",
		Role:       "r",
		PublicID:   "p",
	})
	if !errors.Is(err, activeconv.ErrInvalidExecAuthEnvelope) || !errors.Is(err, sdkexthelper.ErrInvalidExecAuthEnvelope) {
		t.Fatalf("expected ErrInvalidExecAuthEnvelope identity across shim, got %v", err)
	}
}
