package main

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execagents"
)

func TestProofVerifier_RunCLI(t *testing.T) {
	t.Parallel()

	t.Run("version", func(t *testing.T) {
		t.Parallel()
		var out, errBuf bytes.Buffer
		code := execagents.RunCLI(
			"nectere-proof-verifier",
			execagents.NewProofVerifierEngine(),
			[]string{"--version"},
			strings.NewReader(""),
			&out,
			&errBuf,
		)
		if code != 0 {
			t.Fatalf("--version exit=%d stderr=%q", code, errBuf.String())
		}
		want := "nectere-proof-verifier " + activeconv.BinaryVersion + "\n"
		if out.String() != want {
			t.Fatalf("--version stdout=%q, want %q", out.String(), want)
		}
	})

	t.Run("oneshot_init", func(t *testing.T) {
		t.Parallel()
		var out, errBuf bytes.Buffer
		code := execagents.RunCLI(
			"nectere-proof-verifier",
			execagents.NewProofVerifierEngine(),
			[]string{"--oneshot"},
			strings.NewReader(`{"id":"init-1","type":"init"}`+"\n"),
			&out,
			&errBuf,
		)
		if code != 0 {
			t.Fatalf("--oneshot init exit=%d stderr=%q stdout=%q", code, errBuf.String(), out.String())
		}
		var resp execagents.OutgoingMessage
		if err := json.Unmarshal(out.Bytes(), &resp); err != nil {
			t.Fatalf("decode init response: %v (raw=%q)", err, out.String())
		}
		if !resp.OK || !resp.ZeroLLMTokens || resp.ID != "init-1" || len(resp.Capabilities) == 0 {
			t.Fatalf("unexpected init response: %+v", resp)
		}
	})

	t.Run("oneshot_invalid_json", func(t *testing.T) {
		t.Parallel()
		var out, errBuf bytes.Buffer
		code := execagents.RunCLI(
			"nectere-proof-verifier",
			execagents.NewProofVerifierEngine(),
			[]string{"--oneshot"},
			strings.NewReader("{not-json\n"),
			&out,
			&errBuf,
		)
		if code == 0 {
			t.Fatalf("expected non-zero exit for invalid JSON, got 0 (stdout=%q)", out.String())
		}
	})

	t.Run("stream_init_and_eof", func(t *testing.T) {
		t.Parallel()
		var out, errBuf bytes.Buffer
		code := execagents.RunCLI(
			"nectere-proof-verifier",
			execagents.NewProofVerifierEngine(),
			nil,
			strings.NewReader(`{"id":"init-stream","type":"init"}`+"\n"),
			&out,
			&errBuf,
		)
		if code != 0 {
			t.Fatalf("stream init exit=%d stderr=%q stdout=%q", code, errBuf.String(), out.String())
		}
		var resp execagents.OutgoingMessage
		if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &resp); err != nil {
			t.Fatalf("decode stream init response: %v (raw=%q)", err, out.String())
		}
		if !resp.OK || resp.ID != "init-stream" {
			t.Fatalf("unexpected stream init response: %+v", resp)
		}
	})
}

func TestProofVerifier_Binary(t *testing.T) {
	t.Parallel()

	binName := "nectere-proof-verifier"
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	binPath := filepath.Join(t.TempDir(), binName)

	build := exec.Command("go", "build", "-o", binPath, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, string(out))
	}

	t.Run("version", func(t *testing.T) {
		t.Parallel()
		var out, errBuf bytes.Buffer
		cmd := exec.Command(binPath, "--version")
		cmd.Stdout = &out
		cmd.Stderr = &errBuf
		if err := cmd.Run(); err != nil {
			t.Fatalf("--version failed: %v stderr=%q", err, errBuf.String())
		}
		want := "nectere-proof-verifier " + activeconv.BinaryVersion + "\n"
		if out.String() != want {
			t.Fatalf("--version stdout=%q, want %q", out.String(), want)
		}
	})

	t.Run("oneshot_init", func(t *testing.T) {
		t.Parallel()
		var out, errBuf bytes.Buffer
		cmd := exec.Command(binPath, "--oneshot")
		cmd.Stdin = strings.NewReader(`{"id":"bin-init-1","type":"init"}` + "\n")
		cmd.Stdout = &out
		cmd.Stderr = &errBuf
		if err := cmd.Run(); err != nil {
			t.Fatalf("--oneshot init failed: %v stderr=%q stdout=%q", err, errBuf.String(), out.String())
		}
		var resp execagents.OutgoingMessage
		if err := json.Unmarshal(out.Bytes(), &resp); err != nil {
			t.Fatalf("decode binary init response: %v (raw=%q)", err, out.String())
		}
		if !resp.OK || !resp.ZeroLLMTokens || resp.ID != "bin-init-1" || len(resp.Capabilities) == 0 {
			t.Fatalf("unexpected binary init response: %+v", resp)
		}
	})
}
