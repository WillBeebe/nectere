package extcheck

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/exthelper"
)

// The member pool intentionally hides process exit status and sends only
// well-formed requests. Exercise malformed frames and CLI exits separately.
func checkCLI(ctx context.Context, path, dir, name string, env exthelper.ExecAuthEnvelope, witness bool) error {
	type frame struct {
		id, kind string
		ok       bool
	}
	var stream bytes.Buffer
	stream.WriteString("{\n")
	enc := json.NewEncoder(&stream)
	payload := json.RawMessage(`{}`)
	if witness {
		payload = json.RawMessage(`{"checks":[{"kind":"artifact_check","inline_content":"ok","must_contain":["ok"]}],"submit_review":false}`)
	}
	for _, msg := range []exthelper.IncomingMessage{
		{ID: "p", Type: "ping"},
		{ID: "bad", Type: "init", ExecAuth: &exthelper.ExecAuthEnvelope{}},
		{ID: "i", Type: "init", ExecAuth: &env},
		{ID: "r", Type: "refresh_token", ExecToken: env.ExecToken},
		{ID: "u", Type: "unknown"},
		{ID: "t", Type: "turn", Payload: payload},
		{ID: "s", Type: "shutdown"},
	} {
		if err := enc.Encode(msg); err != nil {
			return err
		}
	}
	for _, tc := range []struct {
		flag, input string
		exit        int
		replies     []frame
	}{
		{"--version", "", 0, nil},
		{"--unsupported-nectere-flag", "", 2, nil},
		{"--oneshot", `{"id":"p","type":"ping"}`, 0, []frame{{"p", "pong", true}}},
		{"--oneshot", "{", 1, []frame{{"", "turn_result", false}}},
		{"", stream.String(), 0, []frame{
			{"", "error", false}, {"p", "pong", true}, {"bad", "init_ack", false},
			{"i", "init_ack", true}, {"r", "refresh_token_ack", true}, {"u", "error", false},
			{"t", "turn_result", true}, {"s", "shutdown_ack", true},
		}},
	} {
		out, err := probe(ctx, path, dir, tc.flag, tc.input, tc.exit)
		if err != nil {
			return fmt.Errorf("helper %s: %w", tc.flag, err)
		}
		if bytes.Contains(out, []byte(env.ExecToken)) {
			return errors.New("helper echoed its credential on stdout")
		}
		if tc.flag == "--version" {
			parts := strings.Fields(string(out))
			if len(parts) != 2 || parts[0] != filepath.Base(path) {
				return errors.New("expected --version to print the binary name and version")
			}
			continue
		}
		scan := bufio.NewScanner(bytes.NewReader(out))
		scan.Buffer(nil, exthelper.MaxProtocolLineBytes)
		for i, want := range tc.replies {
			// Require an explicit ok bit, including on recoverable errors.
			got := exthelper.OutgoingMessage{OK: !want.ok}
			if !scan.Scan() || json.Unmarshal(scan.Bytes(), &got) != nil ||
				got.ID != want.id || got.Type != want.kind || got.OK != want.ok ||
				!got.ZeroLLMTokens || got.Agent != name || (got.Error == "") != want.ok {
				return fmt.Errorf("helper %s frame %d: expected %s with id %q, ok=%t, agent=%q and zero LLM tokens",
					tc.flag, i+1, want.kind, want.id, want.ok, name)
			}
			if (want.kind == "pong" || want.kind == "init_ack" && want.ok) && got.ProtocolVersion != exthelper.ProtocolVersion {
				return errors.New("incorrect helper protocol version")
			}
		}
		if scan.Scan() || scan.Err() != nil || len(out) > 0 && out[len(out)-1] != '\n' {
			return errors.New("unexpected, oversized or incomplete helper stdout")
		}
	}
	return nil
}

type boundedOutput struct {
	data     bytes.Buffer
	overflow bool
}

func (o *boundedOutput) Write(p []byte) (int, error) {
	if o.data.Len()+len(p) > exthelper.MaxProtocolLineBytes+(64<<10) {
		o.overflow = true
		return 0, errors.New("helper output exceeded limit")
	}
	return o.data.Write(p)
}

func probe(ctx context.Context, path, dir, flag, input string, exit int) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path)
	if flag != "" {
		cmd.Args = append(cmd.Args, flag)
	}
	cmd.Dir = dir
	cmd.Env = []string{"PATH=/usr/bin:/bin", "LANG=C"}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second
	var out boundedOutput
	cmd.Stdout, cmd.Stdin = &out, strings.NewReader(input)
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	err := cmd.Wait()
	// Match the member runtime's cleanup for subprocesses that outlive the CLI.
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var status *exec.ExitError
	if err != nil && !errors.As(err, &status) {
		return nil, err
	}
	if out.overflow || cmd.ProcessState.ExitCode() != exit {
		return nil, fmt.Errorf("invalid output size or exit code %d, expected %d", cmd.ProcessState.ExitCode(), exit)
	}
	return out.data.Bytes(), nil
}
