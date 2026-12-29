package exthelper_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	sdkexthelper "github.com/WillBeebe/nectere/sdk/exthelper"
	"github.com/WillBeebe/nectere/v2/exthelper"
	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

type compatFreezeEngine struct {
	helperVersion string
}

func (e compatFreezeEngine) Name() string           { return "compat-freeze-helper" }
func (e compatFreezeEngine) Capabilities() []string { return []string{"compat/freeze", "mcp/echo"} }
func (e compatFreezeEngine) HelperVersion() string {
	if e.helperVersion != "" {
		return e.helperVersion
	}
	return "1.0.0-freeze"
}

func (compatFreezeEngine) HandleTurn(_ context.Context, _ exthelper.SidecarClient, auth exthelper.ExecAuthEnvelope, req exthelper.TurnRequest) (exthelper.TurnResponse, error) {
	var in struct {
		Op  string `json:"op"`
		Msg string `json:"msg"`
	}
	if err := req.DecodePayload(&in); err != nil {
		return exthelper.TurnResponse{}, err
	}
	switch in.Op {
	case "panic":
		panic("compat simulated panic")
	case "fail":
		return exthelper.TurnResponse{}, errors.New(in.Msg)
	default:
		data := map[string]any{
			"auth_version":   auth.Version,
			"board_seq":      req.BoardSeq,
			"conv_id":        auth.ConversationID,
			"park":           req.Park,
			"sidecar_url":    auth.SidecarURL,
			"swarm_id":       req.SwarmID,
			"task_name":      req.TaskName,
			"turn_type":      req.Type,
			"workspace_root": req.WorkspaceRoot,
		}
		if len(req.Meta) > 0 {
			data["meta"] = req.Meta
		}
		return exthelper.TurnResponse{
			Action:  "echo",
			Summary: in.Msg,
			Data:    data,
		}, nil
	}
}

func TestCompat_WireV1NDJSONFixtureReplay(t *testing.T) {
	inRaw, err := os.ReadFile(filepath.Join("testdata", "wire_v1_compat.in.ndjson"))
	if err != nil {
		t.Fatalf("read input fixture: %v", err)
	}
	outRaw, err := os.ReadFile(filepath.Join("testdata", "wire_v1_compat.out.ndjson"))
	if err != nil {
		t.Fatalf("read expected output fixture: %v", err)
	}

	ephemeralBad := "ephem-bad-" + t.Name()
	ephemeralInit := "ephem-init-" + t.Name()
	ephemeralRot := "ephem-rot-" + t.Name()
	ephemeralTurn := "ephem-turn-" + t.Name()
	inText := string(inRaw)
	inText = strings.ReplaceAll(inText, "__SYNTH_BAD_HOST_TOKEN__", ephemeralBad)
	inText = strings.ReplaceAll(inText, "__SYNTH_INIT_TOKEN__", ephemeralInit)
	inText = strings.ReplaceAll(inText, "__SYNTH_ROTATED_TOKEN__", ephemeralRot)
	inText = strings.ReplaceAll(inText, "__SYNTH_INLINE_TURN_TOKEN__", ephemeralTurn)

	var outBuf bytes.Buffer
	runner := exthelper.NewRunner(compatFreezeEngine{}).WithGetenv(func(string) string { return "" })
	if err := runner.Serve(t.Context(), strings.NewReader(inText), &outBuf); err != nil {
		t.Fatalf("Runner.Serve: %v", err)
	}

	for _, secret := range []string{ephemeralBad, ephemeralInit, ephemeralRot, ephemeralTurn} {
		if strings.Contains(outBuf.String(), secret) {
			t.Fatalf("stdout leaked ephemeral token %q:\n%s", secret, outBuf.String())
		}
	}

	gotLines := strings.Split(strings.TrimSuffix(outBuf.String(), "\n"), "\n")
	wantLines := strings.Split(strings.TrimSuffix(string(outRaw), "\n"), "\n")
	if len(gotLines) != len(wantLines) {
		t.Fatalf("line count mismatch: got %d, want %d\nactual:\n%s", len(gotLines), len(wantLines), outBuf.String())
	}

	wantSDK := sdkexthelper.EffectiveSDKVersion()
	for i := range wantLines {
		var gotMsg, wantMsg exthelper.OutgoingMessage
		if err := json.Unmarshal([]byte(gotLines[i]), &gotMsg); err != nil {
			t.Fatalf("unmarshal actual line %d: %v (%s)", i, err, gotLines[i])
		}
		if err := json.Unmarshal([]byte(wantLines[i]), &wantMsg); err != nil {
			t.Fatalf("unmarshal expected line %d: %v (%s)", i, err, wantLines[i])
		}
		wantMsg.SDKVersion = wantSDKIfSet(wantMsg.SDKVersion, wantSDK)
		gotMsg.DurationMs = 0
		gotMsg.UptimeMs = 0
		wantMsg.DurationMs = 0
		wantMsg.UptimeMs = 0
		if err := compareWireFrame(wantMsg, gotMsg); err != nil {
			t.Fatalf("line %d wire mismatch: %v\ngot:  %s\nwant: %s", i+1, err, gotLines[i], wantLines[i])
		}
	}

	// Verify shutdown aliases ("stop" and "exit") both emit shutdown_ack and exit loop.
	for _, alias := range []string{"stop", "exit"} {
		var aliasOut bytes.Buffer
		seq := fmt.Sprintf("{\"id\":\"s1\",\"type\":%q}\n{\"id\":\"s2\",\"type\":\"ping\"}\n", alias)
		if err := exthelper.ServeStdio(t.Context(), compatFreezeEngine{}, strings.NewReader(seq), &aliasOut); err != nil {
			t.Fatalf("ServeStdio(%q): %v", alias, err)
		}
		lines := strings.Split(strings.TrimSuffix(aliasOut.String(), "\n"), "\n")
		if len(lines) != 1 {
			t.Fatalf("shutdown alias %q expected 1 line before loop exit, got %d: %q", alias, len(lines), aliasOut.String())
		}
		var ack exthelper.OutgoingMessage
		if err := json.Unmarshal([]byte(lines[0]), &ack); err != nil || ack.Type != "shutdown_ack" || !ack.OK || !ack.ZeroLLMTokens {
			t.Fatalf("shutdown alias %q unexpected ack: %+v (%v)", alias, ack, err)
		}
	}
}

func wantSDKIfSet(v, runtimeSDK string) string {
	if v == "" {
		return ""
	}
	return runtimeSDK
}

func compareWireFrame(want, got exthelper.OutgoingMessage) error {
	var errs []string
	if want.ID != got.ID {
		errs = append(errs, fmt.Sprintf("id: want %q, got %q", want.ID, got.ID))
	}
	if want.Type != got.Type {
		errs = append(errs, fmt.Sprintf("type: want %q, got %q", want.Type, got.Type))
	}
	if want.OK != got.OK {
		errs = append(errs, fmt.Sprintf("ok: want %t, got %t", want.OK, got.OK))
	}
	if want.Agent != got.Agent {
		errs = append(errs, fmt.Sprintf("agent: want %q, got %q", want.Agent, got.Agent))
	}
	if want.ProtocolVersion != got.ProtocolVersion {
		errs = append(errs, fmt.Sprintf("protocol_version: want %d, got %d", want.ProtocolVersion, got.ProtocolVersion))
	}
	if want.SDKVersion != got.SDKVersion {
		errs = append(errs, fmt.Sprintf("sdk_version: want %q, got %q", want.SDKVersion, got.SDKVersion))
	}
	if want.HelperVersion != got.HelperVersion {
		errs = append(errs, fmt.Sprintf("helper_version: want %q, got %q", want.HelperVersion, got.HelperVersion))
	}
	if want.HostVersion != got.HostVersion {
		errs = append(errs, fmt.Sprintf("host_version: want %q, got %q", want.HostVersion, got.HostVersion))
	}
	if !slices.Equal(want.Capabilities, got.Capabilities) {
		errs = append(errs, fmt.Sprintf("capabilities: want %v, got %v", want.Capabilities, got.Capabilities))
	}
	if want.Action != got.Action {
		errs = append(errs, fmt.Sprintf("action: want %q, got %q", want.Action, got.Action))
	}
	if want.Summary != got.Summary {
		errs = append(errs, fmt.Sprintf("summary: want %q, got %q", want.Summary, got.Summary))
	}
	if !reflect.DeepEqual(want.Data, got.Data) {
		errs = append(errs, fmt.Sprintf("data: want %#v, got %#v", want.Data, got.Data))
	}
	if want.MCPCalls != got.MCPCalls {
		errs = append(errs, fmt.Sprintf("mcp_calls: want %d, got %d", want.MCPCalls, got.MCPCalls))
	}
	if want.ZeroLLMTokens != got.ZeroLLMTokens {
		errs = append(errs, fmt.Sprintf("zero_llm_tokens: want %t, got %t", want.ZeroLLMTokens, got.ZeroLLMTokens))
	}
	if want.Error != got.Error {
		errs = append(errs, fmt.Sprintf("error: want %q, got %q", want.Error, got.Error))
	}
	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

func TestCompat_DeliberatelyMismatchedProtocolFieldDetected(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "wire_v1_mismatch_fixture.json"))
	if err != nil {
		t.Fatalf("read mismatch fixture: %v", err)
	}
	var fixture struct {
		ExpectedInitAck    exthelper.OutgoingMessage `json:"expected_init_ack"`
		MismatchedInitAck  exthelper.OutgoingMessage `json:"deliberately_mismatched_init_ack"`
		ExpectedTurnResult exthelper.OutgoingMessage `json:"expected_turn_result"`
		MismatchedTurn     exthelper.OutgoingMessage `json:"deliberately_mismatched_turn_result"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("unmarshal mismatch fixture: %v", err)
	}

	if err := compareWireFrame(fixture.ExpectedInitAck, fixture.ExpectedInitAck); err != nil {
		t.Fatalf("identical init_ack should match: %v", err)
	}
	if err := compareWireFrame(fixture.ExpectedTurnResult, fixture.ExpectedTurnResult); err != nil {
		t.Fatalf("identical turn_result should match: %v", err)
	}

	err = compareWireFrame(fixture.ExpectedInitAck, fixture.MismatchedInitAck)
	if err == nil {
		t.Fatal("expected mismatch comparator error for deliberately altered init_ack")
	}
	if !strings.Contains(err.Error(), "protocol_version") || !strings.Contains(err.Error(), "zero_llm_tokens") {
		t.Fatalf("expected protocol_version and zero_llm_tokens diff, got: %v", err)
	}

	err = compareWireFrame(fixture.ExpectedTurnResult, fixture.MismatchedTurn)
	if err == nil {
		t.Fatal("expected mismatch comparator error for deliberately altered turn_result")
	}
	if !strings.Contains(err.Error(), "type:") {
		t.Fatalf("expected type diff, got: %v", err)
	}
}

func TestCompat_ConstructorsAndCLIParity(t *testing.T) {
	if exthelper.ProtocolVersion != 1 {
		t.Fatalf("ProtocolVersion = %d, want 1", exthelper.ProtocolVersion)
	}
	if exthelper.MaxProtocolLineBytes != 8<<20 {
		t.Fatalf("MaxProtocolLineBytes = %d, want %d", exthelper.MaxProtocolLineBytes, 8<<20)
	}

	// Constructor and Runner option surface: NewRunner, WithVersionInfo, WithClientFactory, WithGetenv, SetClient, RunOnce.
	var factoryCalled bool
	r := exthelper.NewRunner(compatFreezeEngine{}).
		WithVersionInfo(sdkexthelper.VersionInfo{
			Binary:        "compat-bin",
			HelperVersion: "1.2.3",
			SDKVersion:    "0.1.0",
			HostVersion:   "2.7.0",
		}).
		WithGetenv(func(k string) string {
			switch k {
			case activeconv.EnvExecSidecarURL:
				return "http://127.0.0.1:18999/"
			case activeconv.EnvExecToken:
				return "env-ephem-token"
			case activeconv.EnvExecSwarmID:
				return "swm-env"
			case activeconv.EnvExecMemberName:
				return "m-env"
			case activeconv.EnvExecRole:
				return "worker"
			case activeconv.EnvExecPublicID:
				return "pub-env"
			default:
				return ""
			}
		}).
		WithClientFactory(func(env exthelper.ExecAuthEnvelope) (exthelper.SidecarClient, error) {
			factoryCalled = true
			return exthelper.NewHTTPClient(env)
		})

	vi := r.VersionInfo()
	if vi.Binary != "compat-bin" || vi.HelperVersion != "1.2.3" || vi.HostVersion != "2.7.0" || vi.ProtocolVersion != 1 {
		t.Fatalf("unexpected VersionInfo: %+v", vi)
	}

	// ExecAuthEnvelope String/GoString never leak ExecToken.
	sampleAuth := exthelper.ExecAuthEnvelope{
		SidecarURL: "http://127.0.0.1:18999/",
		ExecToken:  "never-log-this-token",
		SwarmID:    "swm-env",
		MemberName: "m-env",
		Role:       "worker",
		PublicID:   "pub-env",
	}
	if strings.Contains(sampleAuth.String(), "never-log-this-token") || strings.Contains(sampleAuth.GoString(), "never-log-this-token") {
		t.Fatalf("ExecAuthEnvelope formatting leaked token: %s / %s", sampleAuth.String(), sampleAuth.GoString())
	}
	if !strings.Contains(sampleAuth.String(), "[REDACTED]") {
		t.Fatalf("expected [REDACTED] placeholder in String(): %s", sampleAuth.String())
	}

	// RunOnce bootstraps env via WithGetenv + WithClientFactory and processes raw JSON object as turn.
	resp := r.RunOnce(t.Context(), []byte(`{"op":"echo","msg":"env-oneshot"}`))
	if !resp.OK || !factoryCalled || resp.Type != "turn_result" || resp.Summary != "env-oneshot" {
		t.Fatalf("RunOnce env bootstrap failed: %+v (factoryCalled=%t)", resp, factoryCalled)
	}

	// RunOnce invalid JSON returns structured error envelope without crashing.
	badResp := r.RunOnce(t.Context(), []byte(`{bad-json`))
	if badResp.OK || badResp.Type != "turn_result" || !strings.Contains(badResp.Error, "invalid JSON input") {
		t.Fatalf("RunOnce invalid JSON unexpected response: %+v", badResp)
	}

	// SetClient directly injects a pre-built HTTPClient and normalized auth.
	cli, err := exthelper.NewHTTPClient(sampleAuth)
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	r2 := exthelper.NewRunner(compatFreezeEngine{}).WithGetenv(func(string) string { return "" })
	r2.SetClient(cli, sampleAuth)
	var directOut bytes.Buffer
	if err := r2.Serve(t.Context(), strings.NewReader(`{"id":"d1","type":"turn","payload":{"op":"echo","msg":"setclient-ok"}}`+"\n"+`{"id":"d2","type":"shutdown"}`+"\n"), &directOut); err != nil {
		t.Fatalf("Serve after SetClient: %v", err)
	}
	if !strings.Contains(directOut.String(), `"summary":"setclient-ok"`) || !strings.Contains(directOut.String(), `"conv_id":"exec:swm-env:m-env"`) {
		t.Fatalf("Serve after SetClient missing normalized auth fields: %s", directOut.String())
	}

	// RunCLI flags: --help -> 0, unknown flag -> 2, --oneshot --input file -> 0, failing --oneshot -> 1.
	var stdout, stderr bytes.Buffer
	if code := exthelper.RunCLI("compat-cli", compatFreezeEngine{}, []string{"--help"}, strings.NewReader(""), &stdout, &stderr); code != 0 {
		t.Fatalf("--help exit %d, want 0 (%s)", code, stderr.String())
	}
	stdout.Reset()
	stderr.Reset()
	if code := exthelper.RunCLI("compat-cli", compatFreezeEngine{}, []string{"--bogus-compat-flag"}, strings.NewReader(""), &stdout, &stderr); code != 2 {
		t.Fatalf("unknown flag exit %d, want 2", code)
	}

	inputPath := filepath.Join(t.TempDir(), "oneshot.json")
	if err := os.WriteFile(inputPath, []byte(`{"id":"o1","type":"turn","payload":{"op":"echo","msg":"from-file"}}`), 0o600); err != nil {
		t.Fatalf("write oneshot input: %v", err)
	}
	stdout.Reset()
	stderr.Reset()
	if code := exthelper.RunCLI("compat-cli", compatFreezeEngine{}, []string{"--oneshot", "--input", inputPath}, strings.NewReader(""), &stdout, &stderr); code != 0 {
		t.Fatalf("--oneshot --input exit %d: %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), `"summary":"from-file"`) {
		t.Fatalf("--oneshot output missing summary: %s", stdout.String())
	}

	stdout.Reset()
	stderr.Reset()
	if code := exthelper.RunCLI("compat-cli", compatFreezeEngine{}, []string{"--oneshot"}, strings.NewReader(`{"id":"o2","type":"turn","payload":{"op":"fail","msg":"boom"}}`), &stdout, &stderr); code != 1 {
		t.Fatalf("failing --oneshot exit %d, want 1", code)
	}
	if !strings.Contains(stdout.String(), `"ok":false`) || !strings.Contains(stdout.String(), `"boom"`) {
		t.Fatalf("failing --oneshot unexpected stdout: %s", stdout.String())
	}

	// SubprocessEnv strips sensitive sidecar/auth vars while keeping proxy/PATH settings.
	sanitized := exthelper.SubprocessEnv([]string{
		"PATH=/usr/bin",
		"HTTP_PROXY=http://127.0.0.1:8888",
		"NECTERE_EXEC_AUTH_ENVELOPE={}",
		"NECTERE_EXEC_TOKEN=secret",
		"ANTIGRAVITY_CSRF_TOKEN=csrf",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN=ui",
		"ANTIGRAVITY_LS_ADDRESS=127.0.0.1:1",
		"NECTERE_RUNTIME_FILE=/tmp/rt",
		"ANTIGRAVITY_DAG_RUNTIME_FILE=/tmp/dag",
	})
	wantEnv := []string{"PATH=/usr/bin", "HTTP_PROXY=http://127.0.0.1:8888"}
	if !slices.Equal(sanitized, wantEnv) {
		t.Fatalf("SubprocessEnv = %q, want %q", sanitized, wantEnv)
	}
}

type blockingTurnEngine struct {
	started chan struct{}
	ctxErr  chan error
}

func (blockingTurnEngine) Name() string           { return "blocking-engine" }
func (blockingTurnEngine) Capabilities() []string { return []string{"block"} }
func (e blockingTurnEngine) HandleTurn(ctx context.Context, _ exthelper.SidecarClient, _ exthelper.ExecAuthEnvelope, _ exthelper.TurnRequest) (exthelper.TurnResponse, error) {
	close(e.started)
	<-ctx.Done()
	e.ctxErr <- ctx.Err()
	return exthelper.TurnResponse{}, ctx.Err()
}

func TestCompat_CancellationModes(t *testing.T) {
	// 1. Pre-cancelled context on Serve and RunOnce.
	preCtx, cancel := context.WithCancel(t.Context())
	cancel()

	var out bytes.Buffer
	err := exthelper.NewRunner(compatFreezeEngine{}).Serve(preCtx, strings.NewReader(`{"id":"1","type":"ping"}`+"\n"), &out)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Serve pre-cancelled err = %v, want context.Canceled", err)
	}
	if out.Len() != 0 {
		t.Fatalf("Serve pre-cancelled should emit 0 frames, got %q", out.String())
	}

	ro := exthelper.NewRunner(compatFreezeEngine{}).WithGetenv(func(string) string { return "" }).RunOnce(preCtx, []byte(`{"id":"1","type":"ping"}`))
	if ro.OK || !strings.Contains(ro.Error, context.Canceled.Error()) {
		t.Fatalf("RunOnce pre-cancelled unexpected resp: %+v", ro)
	}

	// 2. Mid-turn pipe cancellation.
	eng := blockingTurnEngine{
		started: make(chan struct{}),
		ctxErr:  make(chan error, 1),
	}
	pr, pw := io.Pipe()
	turnCtx, turnCancel := context.WithCancel(t.Context())
	serveDone := make(chan error, 1)
	var pipeOut bytes.Buffer
	go func() {
		serveDone <- exthelper.NewRunner(eng).WithGetenv(func(string) string { return "" }).Serve(turnCtx, pr, &pipeOut)
	}()

	_, _ = io.WriteString(pw, `{"id":"c1","type":"turn","payload":{"msg":"wait"}}`+"\n")
	<-eng.started
	turnCancel()
	if gotErr := <-eng.ctxErr; !errors.Is(gotErr, context.Canceled) {
		t.Fatalf("HandleTurn ctx err = %v, want context.Canceled", gotErr)
	}
	_ = pw.Close()
	if err := <-serveDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-turn Serve err = %v, want context.Canceled", err)
	}

	// 3. HTTPClient request deadline exceeded.
	release := make(chan struct{})
	defer close(release)
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer slowSrv.Close()

	cli, err := exthelper.NewHTTPClient(exthelper.ExecAuthEnvelope{
		SidecarURL: slowSrv.URL,
		ExecToken:  "ephem-deadline-tok",
		SwarmID:    "swm-d",
		MemberName: "m-d",
		Role:       "worker",
		PublicID:   "pub-d",
	})
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	deadCtx, deadCancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
	defer deadCancel()
	var dst map[string]any
	if err := cli.GetJSON(deadCtx, "/api/health", &dst); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("GetJSON deadline err = %v, want context.DeadlineExceeded", err)
	}
}

func TestCompat_ScannerLimitAndResponseCap(t *testing.T) {
	// 1. Frame just below MaxProtocolLineBytes (8 MiB) succeeds.
	padLen := exthelper.MaxProtocolLineBytes - 512
	bigMsg := strings.Repeat("a", padLen)
	validFrame := fmt.Sprintf(`{"id":"big1","type":"turn","payload":{"op":"echo","msg":%q}}`+"\n", bigMsg)
	if len(validFrame) >= exthelper.MaxProtocolLineBytes {
		t.Fatalf("test setup bug: validFrame %d >= MaxProtocolLineBytes %d", len(validFrame), exthelper.MaxProtocolLineBytes)
	}
	var out bytes.Buffer
	if err := exthelper.NewRunner(compatFreezeEngine{}).WithGetenv(func(string) string { return "" }).Serve(t.Context(), strings.NewReader(validFrame), &out); err != nil {
		t.Fatalf("frame below MaxProtocolLineBytes failed: %v", err)
	}
	if !strings.Contains(out.String(), `"ok":true`) {
		t.Fatalf("expected ok:true for large valid frame")
	}

	// 2. Frame exceeding MaxProtocolLineBytes fails bufio.Scanner with bufio.ErrTooLong.
	overMsg := strings.Repeat("b", exthelper.MaxProtocolLineBytes+128)
	overFrame := fmt.Sprintf(`{"id":"big2","type":"turn","payload":{"op":"echo","msg":%q}}`+"\n", overMsg)
	err := exthelper.NewRunner(compatFreezeEngine{}).WithGetenv(func(string) string { return "" }).Serve(t.Context(), strings.NewReader(overFrame), io.Discard)
	if !errors.Is(err, bufio.ErrTooLong) {
		t.Fatalf("oversized Serve err = %v, want wrapping bufio.ErrTooLong", err)
	}

	// 3. RunOnce rejects payload exceeding MaxProtocolLineBytes.
	oversizedSlice := bytes.Repeat([]byte("c"), exthelper.MaxProtocolLineBytes+1)
	ro := exthelper.NewRunner(compatFreezeEngine{}).WithGetenv(func(string) string { return "" }).RunOnce(t.Context(), oversizedSlice)
	if ro.OK || !strings.Contains(ro.Error, "exceeds maximum size") {
		t.Fatalf("oversized RunOnce resp = %+v, want exceeds maximum size error", ro)
	}

	// 4. Sidecar HTTPClient enforces 16 MiB response cap (both in JSON payload and trailing bytes).
	const maxResp = 16 << 20
	var mode string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch mode {
		case "under":
			_, _ = io.WriteString(w, `{"status":"ok","pad":"`)
			_, _ = w.Write(bytes.Repeat([]byte("x"), 1024))
			_, _ = io.WriteString(w, `"}`)
		case "over-json":
			_, _ = io.WriteString(w, `{"status":"`)
			_, _ = w.Write(bytes.Repeat([]byte("y"), maxResp+64))
			_, _ = io.WriteString(w, `"}`)
		case "over-trailing":
			_, _ = io.WriteString(w, `{"status":"ok"}`)
			_, _ = w.Write(bytes.Repeat([]byte(" "), maxResp+64))
		}
	}))
	defer srv.Close()

	cli, err := exthelper.NewHTTPClient(exthelper.ExecAuthEnvelope{
		SidecarURL: srv.URL,
		ExecToken:  "ephem-cap-tok",
		SwarmID:    "swm-cap",
		MemberName: "m-cap",
		Role:       "worker",
		PublicID:   "pub-cap",
	})
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}

	var decoded map[string]any
	mode = "under"
	if err := cli.GetJSON(t.Context(), "/api/cap", &decoded); err != nil {
		t.Fatalf("under-cap GetJSON failed: %v", err)
	}

	mode = "over-json"
	if err := cli.GetJSON(t.Context(), "/api/cap", &decoded); err == nil || !strings.Contains(err.Error(), "exceeds 16777216 byte cap") {
		t.Fatalf("over-json GetJSON err = %v, want 16 MiB cap error", err)
	}

	mode = "over-trailing"
	if err := cli.GetJSON(t.Context(), "/api/cap", &decoded); err == nil || !strings.Contains(err.Error(), "exceeds 16777216 byte cap") {
		t.Fatalf("over-trailing GetJSON err = %v, want 16 MiB cap error", err)
	}
}

func TestCompat_SidecarClientSecurityRotationAndErrors(t *testing.T) {
	// 1. Loopback and structural auth envelope restrictions.
	validBase := exthelper.ExecAuthEnvelope{
		SidecarURL: "http://127.0.0.1:18999",
		ExecToken:  "ephem-sec-tok",
		SwarmID:    "swm-sec",
		MemberName: "m-sec",
		Role:       "worker",
		PublicID:   "pub-sec",
	}
	for _, tc := range []struct {
		name   string
		mutate func(*exthelper.ExecAuthEnvelope)
	}{
		{"remote_https_domain", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "https://nonloopback.example.invalid" }},
		{"remote_rfc5737_ip", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "http://198.51.100.10:8080" }},
		{"ftp_scheme", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "ftp://127.0.0.1:8080" }},
		{"userinfo_in_url", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "http://user:pass@127.0.0.1:8080" }},
		{"query_in_url", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "http://127.0.0.1:8080?x=1" }},
		{"fragment_in_url", func(e *exthelper.ExecAuthEnvelope) { e.SidecarURL = "http://127.0.0.1:8080#frag" }},
		{"control_char_token", func(e *exthelper.ExecAuthEnvelope) { e.ExecToken = "bad\ntok" }},
		{"unsupported_version", func(e *exthelper.ExecAuthEnvelope) { e.Version = 2 }},
		{"missing_swarm", func(e *exthelper.ExecAuthEnvelope) { e.SwarmID = "" }},
		{"missing_member", func(e *exthelper.ExecAuthEnvelope) { e.MemberName = "" }},
		{"missing_role", func(e *exthelper.ExecAuthEnvelope) { e.Role = "" }},
		{"missing_public_id", func(e *exthelper.ExecAuthEnvelope) { e.PublicID = "" }},
	} {
		env := validBase
		tc.mutate(&env)
		if _, err := exthelper.NewHTTPClient(env); !errors.Is(err, activeconv.ErrInvalidExecAuthEnvelope) {
			t.Fatalf("%s: err = %v, want ErrInvalidExecAuthEnvelope", tc.name, err)
		}
	}

	// IPv6 loopback [::1] and localhost must pass.
	for _, hostURL := range []string{"http://[::1]:18999/", "http://localhost:18999/"} {
		env := validBase
		env.SidecarURL = hostURL
		if _, err := exthelper.NewHTTPClient(env); err != nil {
			t.Fatalf("expected valid loopback URL %q, got err: %v", hostURL, err)
		}
	}

	// 2. HTTP proxy bypass + redirect refusal + token rotation + stale credential + MCP/HTTP error envelopes.
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")

	var mu sync.Mutex
	activeTok := "ephem-rot-1"
	redirectTargetHit := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect-target":
			mu.Lock()
			redirectTargetHit = true
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case "/redirect":
			http.Redirect(w, r, "/redirect-target", http.StatusTemporaryRedirect)
		case "/err500":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, strings.Repeat("E", 350))
		case "/api/mcp/call":
			var body struct {
				Name      string         `json:"name"`
				Arguments map[string]any `json:"arguments"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			wantTok := activeTok
			mu.Unlock()

			hdrTok := r.Header.Get("X-Nectere-Exec-Token")
			authHdr := r.Header.Get("Authorization")
			argTok, _ := body.Arguments["_caller_exec_token"].(string)
			if hdrTok != wantTok || authHdr != "Bearer "+wantTok || argTok != wantTok {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = io.WriteString(w, "stale or revoked exec token")
				return
			}
			w.Header().Set("Content-Type", "application/json")
			if body.Arguments["is_error"] == true {
				_ = json.NewEncoder(w).Encode(exthelper.MCPCallResult{
					IsError: true,
					Content: []exthelper.MCPContentBlock{{Type: "text", Text: "permission denied for " + body.Name}},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(exthelper.MCPCallResult{
				Content: []exthelper.MCPContentBlock{{Type: "text", Text: body.Name + ":ok"}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	env := validBase
	env.SidecarURL = srv.URL
	env.ExecToken = "ephem-rot-1"
	cli, err := exthelper.NewHTTPClient(env)
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}

	callerArgs := map[string]any{"swarm_id": "swm-sec"}
	res, err := cli.CallMCP(t.Context(), "mcp_nectere_nex_swarm_status", callerArgs)
	if err != nil || res.FirstText() != "nex_swarm_status:ok" {
		t.Fatalf("CallMCP initial failed: res=%+v err=%v", res, err)
	}
	if _, leaked := callerArgs["_caller_exec_token"]; leaked {
		t.Fatal("CallMCP mutated caller args map with _caller_exec_token")
	}

	// Rotate server-side active token so client's initial token becomes stale -> HTTP 401.
	mu.Lock()
	activeTok = "ephem-rot-2"
	mu.Unlock()
	if _, err := cli.CallMCP(t.Context(), "nex_swarm_status", nil); err == nil || !strings.Contains(err.Error(), "HTTP 401") {
		t.Fatalf("stale token expected HTTP 401 error, got: %v", err)
	}

	// Invalid UpdateToken (empty / control char) must be ignored and keep client usable after valid UpdateToken.
	cli.UpdateToken("")
	cli.UpdateToken("bad\nctrl")
	cli.UpdateToken("ephem-rot-2")
	res, err = cli.CallMCP(t.Context(), "nex_swarm_status", nil)
	if err != nil || res.FirstText() != "nex_swarm_status:ok" {
		t.Fatalf("CallMCP after rotation failed: res=%+v err=%v", res, err)
	}

	// Redirect refusal: 307 returns error and never follows redirect.
	if err := cli.GetJSON(t.Context(), "/redirect", &map[string]any{}); err == nil || !strings.Contains(err.Error(), "HTTP 307") {
		t.Fatalf("expected HTTP 307 refusal, got: %v", err)
	}
	mu.Lock()
	hit := redirectTargetHit
	mu.Unlock()
	if hit {
		t.Fatal("HTTPClient followed redirect unexpectedly")
	}

	// Error truncation at 259 chars + MCP IsError envelope.
	err = cli.GetJSON(t.Context(), "/err500", &map[string]any{})
	if err == nil || !strings.Contains(err.Error(), "HTTP 500:") || !strings.HasSuffix(err.Error(), "...") {
		t.Fatalf("expected truncated HTTP 500 error, got: %v", err)
	}
	if _, err := cli.CallMCP(t.Context(), "nex_swarm_status", map[string]any{"is_error": true}); err == nil || !strings.Contains(err.Error(), "mcp nex_swarm_status error: permission denied") {
		t.Fatalf("expected MCP IsError envelope error, got: %v", err)
	}
}

func TestCompat_FrozenHelperCompiledAgainstV2ExthelperInterface(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping external frozen helper compilation in -short mode")
	}
	repoRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	sdkDir := filepath.Join(repoRoot, "sdk")
	if _, err := os.Stat(filepath.Join(repoRoot, "go.mod")); err != nil {
		t.Fatalf("expected root go.mod at %s: %v", repoRoot, err)
	}
	if _, err := os.Stat(filepath.Join(sdkDir, "go.mod")); err != nil {
		t.Fatalf("expected sdk go.mod at %s: %v", sdkDir, err)
	}

	extDir := t.TempDir()
	goMod := fmt.Sprintf(
		"module example.com/frozen-v2-compat-helper\n\ngo 1.27.0\n\nrequire (\n\tgithub.com/WillBeebe/nectere/sdk v0.1.0 // indirect\n\tgithub.com/WillBeebe/nectere/v2 v2.7.0\n)\n\nreplace github.com/WillBeebe/nectere/v2 => %s\nreplace github.com/WillBeebe/nectere/sdk => %s\n",
		repoRoot, sdkDir,
	)
	if err := os.WriteFile(filepath.Join(extDir, "go.mod"), []byte(goMod), 0o600); err != nil {
		t.Fatalf("write temp go.mod: %v", err)
	}

	mainGo := `package main

import (
	"context"
	"errors"
	"os"

	"github.com/WillBeebe/nectere/v2/exthelper"
)

type frozenEngine struct{}

func (frozenEngine) Name() string           { return "frozen-v2-helper" }
func (frozenEngine) Capabilities() []string { return []string{"compat/v2-shim"} }
func (frozenEngine) HelperVersion() string  { return "0.0.1-frozen" }

func (frozenEngine) HandleTurn(ctx context.Context, client exthelper.SidecarClient, auth exthelper.ExecAuthEnvelope, req exthelper.TurnRequest) (exthelper.TurnResponse, error) {
	if client == nil {
		return exthelper.TurnResponse{}, errors.New("missing SidecarClient")
	}
	var in struct {
		Tool string ` + "`json:\"tool\"`" + `
	}
	if err := req.DecodePayload(&in); err != nil {
		return exthelper.TurnResponse{}, err
	}
	res, err := client.CallMCP(ctx, in.Tool, map[string]any{"swarm_id": auth.SwarmID})
	if err != nil {
		return exthelper.TurnResponse{}, err
	}
	return exthelper.TurnResponse{
		Action:   "mcp-called",
		Summary:  res.FirstText(),
		Data:     map[string]any{"conv_id": auth.ConversationID, "role": auth.Role},
		MCPCalls: 1,
	}, nil
}

func main() {
	os.Exit(exthelper.RunCLI("frozen-v2-helper", frozenEngine{}, os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
`
	if err := os.WriteFile(filepath.Join(extDir, "main.go"), []byte(mainGo), 0o600); err != nil {
		t.Fatalf("write temp main.go: %v", err)
	}

	cmdEnv := append(os.Environ(), "GOWORK=off", "GOPROXY=off")

	// Check dependency closure of the frozen v2/exthelper consumer: no nectere-extensions, no daemon internal/swarm/mcp/sqlite.
	depsCmd := exec.CommandContext(t.Context(), "go", "list", "-deps", ".")
	depsCmd.Dir = extDir
	depsCmd.Env = cmdEnv
	depsOut, err := depsCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps frozen helper failed: %v\n%s", err, string(depsOut))
	}
	var sawV2Exthelper, sawSDKExthelper bool
	for line := range strings.SplitSeq(strings.TrimSpace(string(depsOut)), "\n") {
		pkg := strings.TrimSpace(line)
		switch pkg {
		case "github.com/WillBeebe/nectere/v2/exthelper":
			sawV2Exthelper = true
		case "github.com/WillBeebe/nectere/sdk/exthelper":
			sawSDKExthelper = true
		}
		for _, forbidden := range []string{
			"nectere-extensions",
			"internal/swarm",
			"internal/server",
			"internal/mcp",
			"modernc.org",
			"sqlite",
		} {
			if strings.Contains(pkg, forbidden) {
				t.Fatalf("frozen helper pulled forbidden dependency %q (%s)", pkg, forbidden)
			}
		}
	}
	if !sawV2Exthelper || !sawSDKExthelper {
		t.Fatalf("expected both v2/exthelper (%t) and sdk/exthelper (%t) in frozen helper deps", sawV2Exthelper, sawSDKExthelper)
	}

	binPath := filepath.Join(extDir, "frozen-v2-helper")
	buildCmd := exec.CommandContext(t.Context(), "go", "build", "-o", binPath, ".")
	buildCmd.Dir = extDir
	buildCmd.Env = cmdEnv
	if buildOut, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build frozen helper failed: %v\n%s", err, string(buildOut))
	}

	verJSONOut, err := exec.CommandContext(t.Context(), binPath, "--version-json").Output()
	if err != nil {
		t.Fatalf("frozen helper --version-json failed: %v", err)
	}
	var vi sdkexthelper.VersionInfo
	if err := json.Unmarshal(verJSONOut, &vi); err != nil {
		t.Fatalf("decode --version-json: %v", err)
	}
	if vi.HelperVersion != "0.0.1-frozen" || vi.ProtocolVersion != exthelper.ProtocolVersion || vi.HostVersion != activeconv.BinaryVersion {
		t.Fatalf("unexpected frozen helper --version-json: %+v", vi)
	}

	var mu sync.Mutex
	activeTok := "ephem-frozen-1"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		wantTok := activeTok
		mu.Unlock()
		if r.Header.Get("X-Nectere-Exec-Token") != wantTok {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, "stale token")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(exthelper.MCPCallResult{
			Content: []exthelper.MCPContentBlock{{Type: "text", Text: "frozen-sidecar-ok"}},
		})
	}))
	defer srv.Close()

	// Execute synchronous request/response NDJSON dialog over stdio pipes to test:
	// init -> turn (valid) -> server token rotation -> stale-token turn (401) -> refresh_token -> turn (valid) -> shutdown.
	runCmd := exec.CommandContext(t.Context(), binPath)
	runCmd.Env = []string{"PATH=/usr/bin:/bin", "LANG=C"}
	inPipe, err := runCmd.StdinPipe()
	if err != nil {
		t.Fatalf("StdinPipe: %v", err)
	}
	outPipe, err := runCmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	if err := runCmd.Start(); err != nil {
		t.Fatalf("start frozen helper: %v", err)
	}

	enc := json.NewEncoder(inPipe)
	scanner := bufio.NewScanner(outPipe)
	sendRecv := func(msg exthelper.IncomingMessage) exthelper.OutgoingMessage {
		t.Helper()
		if err := enc.Encode(msg); err != nil {
			t.Fatalf("encode %s (%s): %v", msg.ID, msg.Type, err)
		}
		if !scanner.Scan() {
			t.Fatalf("EOF scanning response to %s (%s): %v", msg.ID, msg.Type, scanner.Err())
		}
		rawLine := scanner.Text()
		if strings.Contains(rawLine, "ephem-frozen-1") || strings.Contains(rawLine, "ephem-frozen-2") {
			t.Fatalf("frozen helper leaked exec token on frame %s: %s", msg.ID, rawLine)
		}
		var out exthelper.OutgoingMessage
		if err := json.Unmarshal([]byte(rawLine), &out); err != nil {
			t.Fatalf("decode response to %s (%s): %v (%s)", msg.ID, msg.Type, err, rawLine)
		}
		return out
	}

	ack := sendRecv(exthelper.IncomingMessage{
		ID:          "1",
		Type:        "init",
		HostVersion: "2.7.0",
		ExecAuth: &exthelper.ExecAuthEnvelope{
			SidecarURL: srv.URL,
			ExecToken:  "ephem-frozen-1",
			SwarmID:    "swm-frozen",
			MemberName: "frozen-m1",
			Role:       "verifier",
			PublicID:   "pub-frozen-1",
		},
	})
	if !ack.OK || ack.Type != "init_ack" || ack.ProtocolVersion != 1 || ack.HostVersion != "2.7.0" {
		t.Fatalf("unexpected frozen init_ack: %+v", ack)
	}

	turn1 := sendRecv(exthelper.IncomingMessage{ID: "2", Type: "turn", Payload: json.RawMessage(`{"tool":"nex_swarm_status"}`)})
	if !turn1.OK || turn1.Summary != "frozen-sidecar-ok" || turn1.MCPCalls != 1 {
		t.Fatalf("unexpected frozen turn1: %+v", turn1)
	}

	// Rotate server token while helper still holds ephem-frozen-1 -> stale credential 401 failure.
	mu.Lock()
	activeTok = "ephem-frozen-2"
	mu.Unlock()
	staleTurn := sendRecv(exthelper.IncomingMessage{ID: "3", Type: "turn", Payload: json.RawMessage(`{"tool":"nex_swarm_status"}`)})
	if staleTurn.OK || !strings.Contains(staleTurn.Error, "HTTP 401") {
		t.Fatalf("expected stale credential HTTP 401 error, got: %+v", staleTurn)
	}

	rotAck := sendRecv(exthelper.IncomingMessage{ID: "4", Type: "refresh_token", ExecToken: "ephem-frozen-2"})
	if !rotAck.OK || rotAck.Type != "refresh_token_ack" {
		t.Fatalf("unexpected refresh_token_ack: %+v", rotAck)
	}

	turn2 := sendRecv(exthelper.IncomingMessage{ID: "5", Type: "turn", Payload: json.RawMessage(`{"tool":"nex_swarm_status"}`)})
	if !turn2.OK || turn2.Summary != "frozen-sidecar-ok" || turn2.MCPCalls != 1 {
		t.Fatalf("unexpected frozen post-rotation turn2: %+v", turn2)
	}

	shutAck := sendRecv(exthelper.IncomingMessage{ID: "6", Type: "shutdown"})
	if !shutAck.OK || shutAck.Type != "shutdown_ack" {
		t.Fatalf("unexpected shutdown_ack: %+v", shutAck)
	}
	_ = inPipe.Close()

	if err := runCmd.Wait(); err != nil {
		t.Fatalf("frozen helper wait failed: %v", err)
	}
}
