package exthelper_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/sdk/exthelper"
)

type goldenEngine struct {
	helperVersion string
}

func (g goldenEngine) Name() string           { return "golden-helper" }
func (g goldenEngine) Capabilities() []string { return []string{"echo", "verify"} }
func (g goldenEngine) HelperVersion() string  { return g.helperVersion }
func (g goldenEngine) HandleTurn(_ context.Context, _ exthelper.SidecarClient, auth exthelper.ExecAuthEnvelope, req exthelper.TurnRequest) (exthelper.TurnResponse, error) {
	if auth.ExecToken != "tok-rotated" {
		return exthelper.TurnResponse{}, errors.New("expected rotated token")
	}
	var payload struct {
		Message string `json:"message"`
	}
	if err := req.DecodePayload(&payload); err != nil {
		return exthelper.TurnResponse{}, err
	}
	return exthelper.TurnResponse{
		Action:  "echo",
		Summary: payload.Message,
		Data: map[string]any{
			"swarm":     req.SwarmID,
			"member":    auth.MemberName,
			"conv_id":   auth.ConversationID,
			"workspace": req.WorkspaceRoot,
		},
	}, nil
}

func normalizeGoldenFrame(t *testing.T, rawLine string) string {
	t.Helper()
	var frame exthelper.OutgoingMessage
	if err := json.Unmarshal([]byte(rawLine), &frame); err != nil {
		t.Fatalf("unmarshal output line %q: %v", rawLine, err)
	}
	frame.UptimeMs = 0
	frame.DurationMs = 0
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(frame); err != nil {
		t.Fatalf("re-encode frame: %v", err)
	}
	return strings.TrimSuffix(buf.String(), "\n")
}

func TestGoldenNDJSONv1(t *testing.T) {
	inBytes, err := os.ReadFile(filepath.Join("testdata", "golden_ndjson_v1.in.ndjson"))
	if err != nil {
		t.Fatalf("read golden input: %v", err)
	}
	wantBytes, err := os.ReadFile(filepath.Join("testdata", "golden_ndjson_v1.out.ndjson"))
	if err != nil {
		t.Fatalf("read golden output: %v", err)
	}

	var out bytes.Buffer
	runner := exthelper.NewRunner(goldenEngine{helperVersion: "1.4.2"}).
		WithGetenv(func(string) string { return "" })
	if err := runner.Serve(t.Context(), bytes.NewReader(inBytes), &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}

	if bytes.Contains(out.Bytes(), []byte("tok-initial")) || bytes.Contains(out.Bytes(), []byte("tok-rotated")) {
		t.Fatalf("stdout leaked exec token: %s", out.String())
	}

	gotLines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	wantLines := strings.Split(strings.TrimSuffix(string(wantBytes), "\n"), "\n")
	if len(gotLines) != len(wantLines) {
		t.Fatalf("got %d lines, want %d:\n%s", len(gotLines), len(wantLines), out.String())
	}
	for i := range wantLines {
		gotNorm := normalizeGoldenFrame(t, gotLines[i])
		if gotNorm != wantLines[i] {
			t.Errorf("frame %d mismatch:\n got: %s\nwant: %s", i+1, gotNorm, wantLines[i])
		}
	}

	ver := runner.VersionInfo()
	if ver.HelperVersion != "1.4.2" || ver.SDKVersion != exthelper.EffectiveSDKVersion() || ver.HostVersion != "2.6.2" || ver.ProtocolVersion != exthelper.ProtocolVersion {
		t.Fatalf("unexpected VersionInfo after init: %+v", ver)
	}
}

type staticEngine struct {
	name string
	fn   func(context.Context, exthelper.SidecarClient, exthelper.ExecAuthEnvelope, exthelper.TurnRequest) (exthelper.TurnResponse, error)
}

func (s staticEngine) Name() string           { return s.name }
func (s staticEngine) Capabilities() []string { return []string{"test"} }
func (s staticEngine) HandleTurn(ctx context.Context, cli exthelper.SidecarClient, auth exthelper.ExecAuthEnvelope, req exthelper.TurnRequest) (exthelper.TurnResponse, error) {
	if s.fn != nil {
		return s.fn(ctx, cli, auth, req)
	}
	return exthelper.TurnResponse{Action: "ok", Summary: "done"}, nil
}

func TestRunner_MalformedAndOversizeFrames(t *testing.T) {
	eng := staticEngine{name: "limit-check"}

	// Oversize line in Serve (> 8 MiB) must fail with bufio.ErrTooLong.
	oversizeLine := `{"id":"big","type":"turn","prompt":"` + strings.Repeat("x", exthelper.MaxProtocolLineBytes) + "\"}\n"
	var out bytes.Buffer
	err := exthelper.NewRunner(eng).WithGetenv(func(string) string { return "" }).Serve(t.Context(), strings.NewReader(oversizeLine), &out)
	if !errors.Is(err, bufio.ErrTooLong) {
		t.Fatalf("expected bufio.ErrTooLong for oversize Serve frame, got %v", err)
	}

	// Oversize payload in RunOnce must fail closed cleanly.
	oversizeBytes := bytes.Repeat([]byte("a"), exthelper.MaxProtocolLineBytes+1)
	resp := exthelper.NewRunner(eng).WithGetenv(func(string) string { return "" }).RunOnce(t.Context(), oversizeBytes)
	if resp.OK || !resp.ZeroLLMTokens || !strings.Contains(resp.Error, "exceeds maximum size") {
		t.Fatalf("expected RunOnce oversize error, got %+v", resp)
	}

	// Oversize stdin and --input file in RunCLI --oneshot must exit 1 with structured error.
	var cliOut, cliErr bytes.Buffer
	code := exthelper.RunCLI("limit-check", eng, []string{"--oneshot"}, bytes.NewReader(oversizeBytes), &cliOut, &cliErr)
	if code != 1 {
		t.Fatalf("expected exit 1 for oversize --oneshot stdin, got %d (out=%s err=%s)", code, cliOut.String(), cliErr.String())
	}
	var oneshotResp exthelper.OutgoingMessage
	if err := json.Unmarshal(cliOut.Bytes(), &oneshotResp); err != nil || oneshotResp.OK || !oneshotResp.ZeroLLMTokens {
		t.Fatalf("unexpected oversize --oneshot output: %v %s", err, cliOut.String())
	}

	bigFile := filepath.Join(t.TempDir(), "oversize.json")
	if err := os.WriteFile(bigFile, oversizeBytes, 0o600); err != nil {
		t.Fatalf("write oversize file: %v", err)
	}
	cliOut.Reset()
	cliErr.Reset()
	code = exthelper.RunCLI("limit-check", eng, []string{"--oneshot", "--input", bigFile}, strings.NewReader(""), &cliOut, &cliErr)
	if code != 1 {
		t.Fatalf("expected exit 1 for oversize --oneshot --input, got %d", code)
	}

	// Malformed JSON frame leaves stream usable for subsequent valid frames.
	stream := "{\n{\"id\":\"ok1\",\"type\":\"ping\"}\n{\"id\":\"bye\",\"type\":\"shutdown\"}\n"
	out.Reset()
	if err := exthelper.NewRunner(eng).WithGetenv(func(string) string { return "" }).Serve(t.Context(), strings.NewReader(stream), &out); err != nil {
		t.Fatalf("Serve recovery: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 frames, got %d: %s", len(lines), out.String())
	}
	var f0, f1 exthelper.OutgoingMessage
	_ = json.Unmarshal([]byte(lines[0]), &f0)
	_ = json.Unmarshal([]byte(lines[1]), &f1)
	if f0.OK || f0.Type != "error" || !f1.OK || f1.Type != "pong" || f1.ID != "ok1" {
		t.Fatalf("unexpected recovery frames: %+v / %+v", f0, f1)
	}
}

func TestRunner_ShutdownAliases(t *testing.T) {
	eng := staticEngine{name: "shutdown-check"}
	for _, cmd := range []string{"shutdown", "stop", "exit"} {
		t.Run(cmd, func(t *testing.T) {
			in := `{"id":"1","type":"` + cmd + `"}` + "\n" + `{"id":"2","type":"ping"}` + "\n"
			var out bytes.Buffer
			if err := exthelper.ServeStdio(t.Context(), eng, strings.NewReader(in), &out); err != nil {
				t.Fatalf("ServeStdio(%s): %v", cmd, err)
			}
			lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
			if len(lines) != 1 {
				t.Fatalf("%s processed trailing lines: %s", cmd, out.String())
			}
			var ack exthelper.OutgoingMessage
			if err := json.Unmarshal([]byte(lines[0]), &ack); err != nil || !ack.OK || ack.Type != "shutdown_ack" || ack.ID != "1" {
				t.Fatalf("unexpected %s ack: %+v (%v)", cmd, ack, err)
			}
		})
	}
}

func TestRunner_Cancellation(t *testing.T) {
	// 1. Pre-cancelled context returns immediately even on a blocking io.Pipe.
	pr, pw := io.Pipe()
	defer pw.Close()
	defer pr.Close()

	preCtx, preCancel := context.WithCancel(t.Context())
	preCancel()
	var out bytes.Buffer
	err := exthelper.NewRunner(staticEngine{name: "cancel-pre"}).WithGetenv(func(string) string { return "" }).Serve(preCtx, pr, &out)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled Serve expected context.Canceled, got %v", err)
	}

	// 2. Mid-turn cancellation aborts turn AND exits Serve loop without hanging on open pipe.
	pr2, pw2 := io.Pipe()
	defer pw2.Close()
	defer pr2.Close()

	ctx, cancel := context.WithCancel(t.Context())
	started := make(chan struct{})
	eng := staticEngine{
		name: "cancel-mid",
		fn: func(turnCtx context.Context, _ exthelper.SidecarClient, _ exthelper.ExecAuthEnvelope, _ exthelper.TurnRequest) (exthelper.TurnResponse, error) {
			close(started)
			<-turnCtx.Done()
			return exthelper.TurnResponse{}, turnCtx.Err()
		},
	}

	var out2 bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- exthelper.NewRunner(eng).WithGetenv(func(string) string { return "" }).Serve(ctx, pr2, &out2)
	}()

	if _, err := io.WriteString(pw2, `{"id":"c1","type":"turn"}`+"\n"); err != nil {
		t.Fatalf("write turn: %v", err)
	}
	<-started
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("mid-turn Serve expected context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve hung waiting on stdin after mid-turn cancellation")
	}

	var resp exthelper.OutgoingMessage
	if err := json.Unmarshal(bytes.TrimSpace(out2.Bytes()), &resp); err != nil {
		t.Fatalf("unmarshal cancelled turn_result: %v (%s)", err, out2.String())
	}
	if resp.OK || resp.Type != "turn_result" || resp.ID != "c1" || !strings.Contains(resp.Error, "canceled") {
		t.Fatalf("unexpected cancelled turn_result: %+v", resp)
	}

	// 3. RunOnce respects cancelled context without invoking engine.
	called := false
	respOnce := exthelper.NewRunner(staticEngine{
		name: "cancel-once",
		fn: func(context.Context, exthelper.SidecarClient, exthelper.ExecAuthEnvelope, exthelper.TurnRequest) (exthelper.TurnResponse, error) {
			called = true
			return exthelper.TurnResponse{Summary: "should-not-run"}, nil
		},
	}).WithGetenv(func(string) string { return "" }).RunOnce(preCtx, []byte(`{"type":"turn"}`))
	if called || respOnce.OK || !strings.Contains(respOnce.Error, "canceled") {
		t.Fatalf("RunOnce with cancelled ctx: called=%v resp=%+v", called, respOnce)
	}
}

func TestRunner_PanicRecoveryAndControlCharValidation(t *testing.T) {
	eng := staticEngine{
		name: "panic-check",
		fn: func(_ context.Context, _ exthelper.SidecarClient, _ exthelper.ExecAuthEnvelope, req exthelper.TurnRequest) (exthelper.TurnResponse, error) {
			if req.Prompt == "boom" {
				panic("simulated crash")
			}
			return exthelper.TurnResponse{Action: "ok", Summary: "recovered"}, nil
		},
	}
	in := strings.Join([]string{
		`{"id":"1","type":"init","host_version":"2.6.2\nbad"}`,
		`{"id":"2","type":"refresh_token","exec_token":"tok\r\nbad"}`,
		`{"id":"3","type":"turn","exec_token":"tok\nbad"}`,
		`{"id":"4","type":"turn","prompt":"boom"}`,
		`{"id":"5","type":"turn","prompt":"after"}`,
		`{"id":"6","type":"shutdown"}`,
	}, "\n") + "\n"
	var out bytes.Buffer
	if err := exthelper.NewRunner(eng).WithGetenv(func(string) string { return "" }).Serve(t.Context(), strings.NewReader(in), &out); err != nil {
		t.Fatalf("Serve: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
	if len(lines) != 6 {
		t.Fatalf("got %d lines, want 6:\n%s", len(lines), out.String())
	}
	wantOK := []bool{false, false, false, false, true, true}
	for i, line := range lines {
		var m exthelper.OutgoingMessage
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("frame %d unmarshal: %v", i, err)
		}
		if m.OK != wantOK[i] || !m.ZeroLLMTokens {
			t.Fatalf("frame %d unexpected: %+v", i, m)
		}
		if i == 3 && !strings.Contains(m.Error, "internal engine panic") {
			t.Fatalf("frame 3 expected panic error, got %+v", m)
		}
		if i == 4 && m.Summary != "recovered" {
			t.Fatalf("frame 4 expected stream recovery, got %+v", m)
		}
	}
}

func TestRunner_EnvBootstrapAndDecodePayload(t *testing.T) {
	rawEnv, err := exthelper.MarshalExecAuthEnvelope(exthelper.ExecAuthEnvelope{
		SidecarURL:    "http://127.0.0.1:19999",
		ExecToken:     "tok-env-1",
		SwarmID:       "swm-env",
		MemberName:    "m",
		Role:          "worker",
		PublicID:      "p",
		WorkspaceRoot: "/ws/env",
	})
	if err != nil {
		t.Fatalf("MarshalExecAuthEnvelope: %v", err)
	}

	var gotSwarm, gotWS, gotMsg string
	eng := staticEngine{
		name: "env-check",
		fn: func(_ context.Context, cli exthelper.SidecarClient, auth exthelper.ExecAuthEnvelope, req exthelper.TurnRequest) (exthelper.TurnResponse, error) {
			if cli == nil || auth.ExecToken != "tok-env-1" {
				return exthelper.TurnResponse{}, errors.New("missing bootstrapped client/auth")
			}
			var p struct {
				Msg string `json:"msg"`
			}
			if err := req.DecodePayload(&p); err != nil {
				return exthelper.TurnResponse{}, err
			}
			gotSwarm, gotWS, gotMsg = req.SwarmID, req.WorkspaceRoot, p.Msg
			return exthelper.TurnResponse{Summary: p.Msg}, nil
		},
	}

	r := exthelper.NewRunner(eng).WithGetenv(func(k string) string {
		if k == exthelper.EnvExecAuthEnvelope {
			return rawEnv
		}
		return ""
	})
	resp := r.RunOnce(t.Context(), []byte(`{"msg":"from-raw"}`))
	if !resp.OK || gotSwarm != "swm-env" || gotWS != "/ws/env" || gotMsg != "from-raw" {
		t.Fatalf("RunOnce env bootstrap failed: resp=%+v swarm=%q ws=%q msg=%q", resp, gotSwarm, gotWS, gotMsg)
	}

	// DecodePayload falls back to JSON object in Prompt and leaves dst unchanged when empty.
	var dst struct {
		K string `json:"k"`
	}
	if err := (exthelper.TurnRequest{Prompt: `{"k":"from-prompt"}`}).DecodePayload(&dst); err != nil || dst.K != "from-prompt" {
		t.Fatalf("DecodePayload prompt fallback: dst=%+v err=%v", dst, err)
	}
	if err := (exthelper.TurnRequest{}).DecodePayload(&dst); err != nil || dst.K != "from-prompt" {
		t.Fatalf("DecodePayload empty changed dst: dst=%+v err=%v", dst, err)
	}
}

func TestVersionReporting_SeparateSDKHelperAndHost(t *testing.T) {
	// 1. Standalone helper without explicit HelperVersion reports SDK version (never a hardcoded host version).
	var out, errBuf bytes.Buffer
	plainEng := staticEngine{name: "plain"}
	if code := exthelper.RunCLI("plain-helper", plainEng, []string{"--version"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("--version exit %d: %s", code, errBuf.String())
	}
	fields := strings.Fields(out.String())
	if len(fields) != 2 || fields[0] != "plain-helper" || fields[1] != exthelper.EffectiveSDKVersion() {
		t.Fatalf("unexpected --version output %q", out.String())
	}

	out.Reset()
	if code := exthelper.RunCLI("plain-helper", plainEng, []string{"--version-json"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("--version-json exit %d", code)
	}
	var vj exthelper.VersionInfo
	if err := json.Unmarshal(out.Bytes(), &vj); err != nil {
		t.Fatalf("unmarshal --version-json: %v", err)
	}
	if vj.Binary != "plain-helper" || vj.SDKVersion != exthelper.EffectiveSDKVersion() || vj.HelperVersion != "" || vj.HostVersion != "" || vj.ProtocolVersion != exthelper.ProtocolVersion {
		t.Fatalf("unexpected standalone --version-json: %+v", vj)
	}

	// 2. Versioned helper + explicit host version reports all three separately.
	out.Reset()
	verEng := goldenEngine{helperVersion: "3.2.1"}
	code := exthelper.RunCLIWithOptions("ver-helper", verEng, []string{"--version"}, strings.NewReader(""), &out, &errBuf, exthelper.CLIOptions{HostVersion: "2.6.2"})
	if code != 0 || strings.TrimSpace(out.String()) != "ver-helper 3.2.1" {
		t.Fatalf("helper version --version got code=%d out=%q", code, out.String())
	}
	out.Reset()
	code = exthelper.RunCLIWithOptions("ver-helper", verEng, []string{"--version-json"}, strings.NewReader(""), &out, &errBuf, exthelper.CLIOptions{HostVersion: "2.6.2"})
	if code != 0 {
		t.Fatalf("ver-helper --version-json exit %d", code)
	}
	vj = exthelper.VersionInfo{}
	if err := json.Unmarshal(out.Bytes(), &vj); err != nil {
		t.Fatalf("unmarshal ver-helper --version-json: %v", err)
	}
	if vj.HelperVersion != "3.2.1" || vj.SDKVersion != exthelper.EffectiveSDKVersion() || vj.HostVersion != "2.6.2" {
		t.Fatalf("expected distinct helper/sdk/host versions, got %+v", vj)
	}

	// 3. Host forwarding shim (HostVersion set, no HelperVersion) preserves "<binary> <hostVersion>" for --version while exposing SDKVersion separately.
	out.Reset()
	code = exthelper.RunCLIWithOptions("nectere-actuator", plainEng, []string{"--version"}, strings.NewReader(""), &out, &errBuf, exthelper.CLIOptions{HostVersion: "2.6.2"})
	if code != 0 || strings.TrimSpace(out.String()) != "nectere-actuator 2.6.2" {
		t.Fatalf("host shim --version got code=%d out=%q", code, out.String())
	}
	out.Reset()
	code = exthelper.RunCLIWithOptions("nectere-actuator", plainEng, []string{"--version-json"}, strings.NewReader(""), &out, &errBuf, exthelper.CLIOptions{HostVersion: "2.6.2"})
	if code != 0 {
		t.Fatalf("host shim --version-json exit %d", code)
	}
	vj = exthelper.VersionInfo{}
	_ = json.Unmarshal(out.Bytes(), &vj)
	if vj.HostVersion != "2.6.2" || vj.SDKVersion != exthelper.EffectiveSDKVersion() || vj.HelperVersion != "" {
		t.Fatalf("unexpected host shim --version-json: %+v", vj)
	}

	// 4. --help exits 0 and unknown flag exits 2.
	out.Reset()
	errBuf.Reset()
	if code := exthelper.RunCLI("plain-helper", plainEng, []string{"--help"}, strings.NewReader(""), &out, &errBuf); code != 0 {
		t.Fatalf("--help expected exit 0, got %d", code)
	}
	if code := exthelper.RunCLI("plain-helper", plainEng, []string{"--unsupported-nectere-flag"}, strings.NewReader(""), &out, &errBuf); code != 2 {
		t.Fatalf("unknown flag expected exit 2, got %d", code)
	}
}
