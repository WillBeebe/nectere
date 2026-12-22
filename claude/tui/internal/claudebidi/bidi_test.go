package claudebidi

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func boolPtr(b bool) *bool { return &b }

func TestBuildBidiCLIArgs(t *testing.T) {
	base := BuildBidiCLIArgs(BidiConfig{
		SessionID:       "sess-1",
		SystemPrompt:    "sys",
		MCPConfigPath:   "/tmp/a/mcp.json",
		ExtraMCPConfigs: []string{"/tmp/b/mcp.json", "/tmp/c/mcp.json"},
		SettingsPath:    "/tmp/a/settings.json",
		Model:           "opus",
		Effort:          "high",
		PermissionMode:  "accept-edits",
		DisallowedTools: []string{"Edit", "Write"},
	})
	wantSubseq := []string{
		"-p",
		"--input-format", "stream-json",
		"--output-format", "stream-json",
		"--verbose",
		"--include-partial-messages",
		"--permission-prompt-tool", "stdio",
		"--session-id", "sess-1",
		"--append-system-prompt", "sys",
		"--mcp-config", "/tmp/a/mcp.json",
		"--mcp-config", "/tmp/b/mcp.json",
		"--mcp-config", "/tmp/c/mcp.json",
		"--strict-mcp-config",
		"--settings", "/tmp/a/settings.json",
		"--model", "opus",
		"--effort", "high",
		"--permission-mode", "acceptEdits",
		"--disallowedTools", "Edit,Write",
	}
	if !slices.Equal(base, wantSubseq) {
		t.Fatalf("BuildBidiCLIArgs mismatch:\ngot:  %q\nwant: %q", base, wantSubseq)
	}

	// Resume mode omits --session-id and --append-system-prompt, uses --resume.
	resArgs := BuildBidiCLIArgs(BidiConfig{
		SessionID:        "sess-2",
		Resume:           true,
		MCPConfigPath:    "/tmp/a/mcp.json",
		StrictMCPConfig:  boolPtr(false),
		SystemPrompt:     "ignored-on-resume",
		PermissionMode:   "yolo",
	})
	if !slices.Contains(resArgs, "--resume") || slices.Contains(resArgs, "--session-id") || slices.Contains(resArgs, "--strict-mcp-config") {
		t.Fatalf("unexpected resume args: %q", resArgs)
	}
	if !slices.Contains(resArgs, "bypassPermissions") {
		t.Fatalf("expected yolo -> bypassPermissions, got %q", resArgs)
	}

	// Fork mode uses --resume <forkFrom> --fork-session --session-id <sid>.
	forkArgs := BuildBidiCLIArgs(BidiConfig{
		SessionID:  "child-1",
		ForkFromID: "parent-1",
	})
	if !slices.Contains(forkArgs, "--fork-session") || !slices.Contains(forkArgs, "parent-1") || !slices.Contains(forkArgs, "child-1") {
		t.Fatalf("unexpected fork args: %q", forkArgs)
	}
}

func TestRejectsBypassPermissionsAsRoot(t *testing.T) {
	ctx := context.Background()
	_, err := StartBidiSession(ctx, BidiConfig{
		Binary:         "/bin/true",
		PermissionMode: "bypassPermissions",
		GetEUID:        func() int { return 0 },
	})
	if !errors.Is(err, ErrRootBypassDisallowed) {
		t.Fatalf("expected ErrRootBypassDisallowed, got %v", err)
	}
	_, err = StartBidiSession(ctx, BidiConfig{
		Binary:         "/bin/true",
		PermissionMode: "yolo",
		GetEUID:        func() int { return 0 },
	})
	if !errors.Is(err, ErrRootBypassDisallowed) {
		t.Fatalf("expected ErrRootBypassDisallowed for yolo, got %v", err)
	}
}

func TestStartBidiSession_RejectsResumeWithoutSessionID(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		sessionID string
	}{
		{"empty", ""},
		{"whitespace", "   \t\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := StartBidiSession(ctx, BidiConfig{
				Binary:    "/bin/true",
				Resume:    true,
				SessionID: tc.sessionID,
			})
			if !errors.Is(err, ErrResumeRequiresSessionID) {
				t.Fatalf("expected ErrResumeRequiresSessionID, got %v", err)
			}
		})
	}
}

func TestPrepareTUIConfigDirAndSymlinkGuards(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	const rawSecret = "secret-sidecar-token-xyz"
	staged, err := PrepareTUIConfigDir(ConfigDirOptions{
		DataDir:         dataDir,
		ConvID:          "conv:abc/123",
		MCPURL:          "http://127.0.0.1:41234/mcp",
		DisableAllHooks: true,
	})
	if err != nil {
		t.Fatalf("PrepareTUIConfigDir: %v", err)
	}
	defer func() { _ = CleanupStagedConfigDir(staged.Dir) }()

	dInfo, err := os.Lstat(staged.Dir)
	if err != nil {
		t.Fatalf("Lstat staged dir: %v", err)
	}
	if dInfo.Mode().Perm() != 0o700 {
		t.Fatalf("staged dir perm = %v, want 0700", dInfo.Mode().Perm())
	}
	rootInfo, err := os.Lstat(filepath.Dir(staged.Dir))
	if err != nil || rootInfo.Mode().Perm() != 0o700 {
		t.Fatalf("claude-tui root perm = %v err=%v, want 0700", rootInfo.Mode().Perm(), err)
	}

	mcpInfo, err := os.Lstat(staged.MCPConfig)
	if err != nil || mcpInfo.Mode().Perm() != 0o600 {
		t.Fatalf("mcp.json perm = %v err=%v, want 0600", mcpInfo.Mode().Perm(), err)
	}
	rawMCP, err := os.ReadFile(staged.MCPConfig)
	if err != nil {
		t.Fatalf("read mcp.json: %v", err)
	}
	mcpText := string(rawMCP)
	var mcpDoc map[string]any
	if err := json.Unmarshal(rawMCP, &mcpDoc); err != nil {
		t.Fatalf("unmarshal mcp.json: %v", err)
	}
	for _, want := range []string{
		"${NECTERE_SIDECAR_TOKEN}",
		"${NECTERE_CONV_ID}",
		"${NECTERE_CONV_SIG}",
		"http://127.0.0.1:41234/mcp",
	} {
		if !strings.Contains(mcpText, want) {
			t.Fatalf("mcp.json missing %q:\n%s", want, mcpText)
		}
	}
	if strings.Contains(mcpText, rawSecret) {
		t.Fatalf("mcp.json leaked raw secret")
	}

	setInfo, err := os.Lstat(staged.SettingsPath)
	if err != nil || setInfo.Mode().Perm() != 0o600 {
		t.Fatalf("settings.json perm = %v err=%v, want 0600", setInfo.Mode().Perm(), err)
	}
	rawSet, err := os.ReadFile(staged.SettingsPath)
	if err != nil || !strings.Contains(string(rawSet), `"disableAllHooks": true`) {
		t.Fatalf("unexpected settings.json: %s err=%v", rawSet, err)
	}

	if err := CleanupStagedConfigDir(staged.Dir); err != nil {
		t.Fatalf("CleanupStagedConfigDir: %v", err)
	}
	if _, err := os.Stat(staged.Dir); !os.IsNotExist(err) {
		t.Fatalf("expected staged dir removed, stat err=%v", err)
	}

	// Symlink ancestor check: symlink between TempDir and DataDir must fail.
	symRoot := t.TempDir()
	realTarget := t.TempDir()
	symParent := filepath.Join(symRoot, "sym")
	if err := os.Symlink(realTarget, symParent); err == nil {
		if _, err := PrepareTUIConfigDir(ConfigDirOptions{
			DataDir: filepath.Join(symParent, "data"),
			ConvID:  "c1",
			MCPURL:  "http://127.0.0.1:1/mcp",
		}); err == nil {
			t.Fatal("expected symlink ancestor rejection")
		}
	}

	// Symlink claude-tui root check.
	symData := t.TempDir()
	if err := os.Symlink(realTarget, filepath.Join(symData, "claude-tui")); err == nil {
		if _, err := PrepareTUIConfigDir(ConfigDirOptions{
			DataDir: symData,
			ConvID:  "c2",
			MCPURL:  "http://127.0.0.1:1/mcp",
		}); err == nil {
			t.Fatal("expected symlink claude-tui rejection")
		}
	}

	// Symlink target file check (mcp.json).
	fileSymData := t.TempDir()
	s1, err := PrepareTUIConfigDir(ConfigDirOptions{
		DataDir: fileSymData,
		ConvID:  "c3",
		MCPURL:  "http://127.0.0.1:1/mcp",
	})
	if err != nil {
		t.Fatalf("initial stage failed: %v", err)
	}
	_ = os.Remove(s1.MCPConfig)
	if err := os.Symlink(filepath.Join(realTarget, "evil.json"), s1.MCPConfig); err == nil {
		if _, err := PrepareTUIConfigDir(ConfigDirOptions{
			DataDir: fileSymData,
			ConvID:  "c3",
			MCPURL:  "http://127.0.0.1:1/mcp",
		}); err == nil {
			t.Fatal("expected symlink mcp.json rejection")
		}
	}
}

func buildFakeClaudeStub(t *testing.T) string {
	t.Helper()
	srcDir := t.TempDir()
	srcPath := filepath.Join(srcDir, "stub.go")
	binPath := filepath.Join(srcDir, "fake-claude")
	const stubSrc = `package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func emit(v any) {
	b, _ := json.Marshal(v)
	fmt.Println(string(b))
}

func main() {
	mode := os.Getenv("FAKE_CLAUDE_MODE")
	if mode == "ignore_sigterm" {
		signal.Ignore(syscall.SIGTERM)
		fmt.Fprintln(os.Stderr, "stub stderr line 1")
		emit(map[string]any{"type": "system", "subtype": "init", "session_id": "s-ignore"})
		select {}
	}

	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh, syscall.SIGINT)
	go func() {
		for s := range sigCh {
			emit(map[string]any{
				"type":    "system",
				"subtype": "signal_received",
				"text":    s.String(),
			})
			if mode == "sigint_exit" {
				os.Exit(0)
			}
		}
	}()

	// Emit init with env diagnostics and MCP server status.
	pgid, _ := syscall.Getpgid(0)
	emit(map[string]any{
		"type":            "system",
		"subtype":         "init",
		"session_id":      "sess-stub-1",
		"model":           "claude-opus-4-6",
		"permissionMode":  "default",
		"transcript_path": "/tmp/fake-transcript.jsonl",
		"mcp_servers": []any{
			map[string]any{"name": "nectere", "status": "connected"},
		},
		"env_check": map[string]any{
			"pid":              os.Getpid(),
			"pgid":             pgid,
			"claudecode":       os.Getenv("CLAUDECODE"),
			"entrypoint":       os.Getenv("CLAUDE_CODE_ENTRYPOINT"),
			"sse_port":         os.Getenv("CLAUDE_CODE_SSE_PORT"),
			"cli_session_id":   os.Getenv("CLAUDE_CODE_SESSION_ID"),
			"worker_bearer":    os.Getenv("NECTERE_WORKER_BEARER"),
			"sidecar_token":    os.Getenv("NECTERE_SIDECAR_TOKEN"),
			"conv_id":          os.Getenv("NECTERE_CONV_ID"),
			"conv_sig":         os.Getenv("NECTERE_CONV_SIG"),
		},
	})
	fmt.Fprintln(os.Stderr, "fake-claude booted")

	// Emit environment observation as a user-visible text event so tests can assert it easily.
	emit(map[string]any{
		"type": "assistant",
		"message": map[string]any{
			"id":    "env-msg",
			"model": "claude-opus-4-6",
			"content": []any{
				map[string]any{
					"type": "text",
					"text": fmt.Sprintf("ENV|%s|%s|%s|%s|%s|%s|%s|%s|%d|%d",
						os.Getenv("CLAUDECODE"),
						os.Getenv("CLAUDE_CODE_ENTRYPOINT"),
						os.Getenv("CLAUDE_CODE_SSE_PORT"),
						os.Getenv("CLAUDE_CODE_SESSION_ID"),
						os.Getenv("NECTERE_WORKER_BEARER"),
						os.Getenv("NECTERE_SIDECAR_TOKEN"),
						os.Getenv("NECTERE_CONV_ID"),
						os.Getenv("NECTERE_CONV_SIG"),
						os.Getpid(), pgid),
				},
			},
		},
	})

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var frame map[string]any
		if json.Unmarshal([]byte(line), &frame) != nil {
			continue
		}
		typ, _ := frame["type"].(string)
		switch typ {
		case "user":
			msg, _ := frame["message"].(map[string]any)
			content, _ := msg["content"].(string)
			switch {
			case content == "ask-tool":
				emit(map[string]any{
					"type":       "control_request",
					"request_id": "ctrl-bash-1",
					"request": map[string]any{
						"subtype":     "can_use_tool",
						"tool_name":   "Bash",
						"tool_use_id": "toolu_1",
						"input": map[string]any{
							"command":     "echo hello",
							"description": "greet",
						},
					},
				})
			case content == "ask-unsupported-control":
				emit(map[string]any{
					"type":       "control_request",
					"request_id": "ctrl-hook-1",
					"request": map[string]any{
						"subtype": "hook_callback",
						"input": map[string]any{
							"hook_event_name": "PreToolUse",
						},
					},
				})
			case content == "ask-empty-control":
				emit(map[string]any{
					"type":       "control_request",
					"request_id": "ctrl-empty-1",
					"request":    map[string]any{},
				})
			case content == "hang-for-interrupt":
				emit(map[string]any{
					"type": "stream_event",
					"event": map[string]any{
						"type": "message_start",
						"message": map[string]any{
							"id":    "msg-hang",
							"model": "claude-opus-4-6",
						},
					},
				})
				emit(map[string]any{
					"type": "stream_event",
					"event": map[string]any{
						"type":  "content_block_delta",
						"index": 0,
						"delta": map[string]any{"type": "text_delta", "text": "thinking..."},
					},
				})
			case content == "stream-turn":
				emit(map[string]any{
					"type": "stream_event",
					"event": map[string]any{
						"type":    "message_start",
						"message": map[string]any{"id": "msg-1", "model": "claude-sonnet-4-6"},
					},
				})
				emit(map[string]any{
					"type": "stream_event",
					"event": map[string]any{
						"type":          "content_block_start",
						"index":         0,
						"content_block": map[string]any{"type": "text", "text": "Hello "},
					},
				})
				emit(map[string]any{
					"type": "stream_event",
					"event": map[string]any{
						"type":  "content_block_delta",
						"index": 0,
						"delta": map[string]any{"type": "text_delta", "text": "world!"},
					},
				})
				emit(map[string]any{
					"type": "result",
					"subtype": "success",
					"result": "Hello world!",
					"num_turns": 1,
					"total_cost_usd": 0.012,
					"duration_ms": 42,
					"usage": map[string]any{
						"input_tokens": 100,
						"output_tokens": 25,
					},
				})
			default:
				emit(map[string]any{
					"type": "result",
					"subtype": "success",
					"result": "echo:" + content,
				})
			}

		case "control_response":
			respWrap, _ := frame["response"].(map[string]any)
			reqID, _ := respWrap["request_id"].(string)
			respSub, _ := respWrap["subtype"].(string)
			if respSub == "error" {
				errStr, _ := respWrap["error"].(string)
				emit(map[string]any{
					"type": "assistant",
					"message": map[string]any{
						"id": "ctrl-err-" + reqID,
						"content": []any{
							map[string]any{
								"type": "text",
								"text": fmt.Sprintf("CTRL_ERR|%s|%s|%s", reqID, respSub, errStr),
							},
						},
					},
				})
				emit(map[string]any{
					"type":    "result",
					"subtype": "success",
					"result":  "handled-error-" + reqID,
				})
				continue
			}
			inner, _ := respWrap["response"].(map[string]any)
			behavior, _ := inner["behavior"].(string)
			upd, _ := inner["updatedInput"].(map[string]any)
			cmdStr, _ := upd["command"].(string)
			msgStr, _ := inner["message"].(string)
			emit(map[string]any{
				"type": "assistant",
				"message": map[string]any{
					"id": "ctrl-echo-" + reqID,
					"content": []any{
						map[string]any{
							"type": "text",
							"text": fmt.Sprintf("CTRL_ACK|%s|%s|%s|%s", reqID, behavior, cmdStr, msgStr),
						},
					},
				},
			})
			emit(map[string]any{
				"type":    "result",
				"subtype": "success",
				"result":  "done-" + behavior,
			})

		case "control_request":
			reqID, _ := frame["request_id"].(string)
			req, _ := frame["request"].(map[string]any)
			sub, _ := req["subtype"].(string)
			switch sub {
			case "set_model", "set_permission_mode":
				emit(map[string]any{
					"type": "control_response",
					"response": map[string]any{
						"subtype":    "success",
						"request_id": reqID,
						"response":   req,
					},
				})
				emit(map[string]any{
					"type": "system",
					"subtype": "mode_updated",
					"text": fmt.Sprintf("SET|%s|%v|%v", sub, req["model"], req["mode"]),
				})
			case "interrupt":
				if mode != "ignore_interrupt" {
					emit(map[string]any{
						"type": "control_response",
						"response": map[string]any{
							"subtype":    "success",
							"request_id": reqID,
						},
					})
					emit(map[string]any{
						"type":     "result",
						"subtype":  "error_during_execution",
						"is_error": true,
						"result":   "interrupted",
					})
				}
			}
		}
	}
	time.Sleep(10 * time.Millisecond)
}
`
	if err := os.WriteFile(srcPath, []byte(stubSrc), 0o600); err != nil {
		t.Fatalf("write stub src: %v", err)
	}
	cmd := exec.Command("go", "build", "-o", binPath, srcPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build fake claude stub: %v\n%s", err, out)
	}
	return binPath
}

func waitEvent(t *testing.T, ch <-chan TurnEvent, pred func(TurnEvent) bool) TurnEvent {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatal("events channel closed before matching event arrived")
			}
			if pred(ev) {
				return ev
			}
		case <-deadline:
			t.Fatal("timed out waiting for TurnEvent")
		}
	}
}

func TestBidiSession_EnvControlStreamingAndInterrupt(t *testing.T) {
	stubBin := buildFakeClaudeStub(t)

	// Pollute parent env with Claude markers that MUST be stripped in child.
	t.Setenv("CLAUDECODE", "1")
	t.Setenv("CLAUDE_CODE_ENTRYPOINT", "cli")
	t.Setenv("CLAUDE_CODE_SSE_PORT", "9999")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "outer-sess")

	ctx := context.Background()
	sess, err := StartBidiSession(ctx, BidiConfig{
		Binary:           stubBin,
		SessionID:        "sess-tui-1",
		SidecarToken:     "tok-sidecar",
		ConvID:           "conv-tui-1",
		ConvSig:          "sig-tui-1",
		InterruptTimeout: 150 * time.Millisecond,
		ShutdownGrace:    300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("StartBidiSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	// Parent env must remain unmutated.
	if os.Getenv("NECTERE_WORKER_BEARER") != "" || os.Getenv("NECTERE_SIDECAR_TOKEN") != "" {
		t.Fatal("parent process environment mutated by StartBidiSession")
	}

	initEv := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "system" && ev.Subtype == "init"
	})
	if len(initEv.MCPServers) != 1 || initEv.MCPServers[0].Name != "nectere" || initEv.MCPServers[0].Status != "connected" {
		t.Fatalf("unexpected MCPServers: %+v", initEv.MCPServers)
	}

	envEv := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "assistant" && strings.HasPrefix(ev.Text, "ENV|")
	})
	parts := strings.Split(envEv.Text, "|")
	// ENV|<cc>|<ep>|<sse>|<csid>|<wb>|<tok>|<cid>|<sig>|<pid>|<pgid>
	if len(parts) != 11 {
		t.Fatalf("unexpected ENV output: %q", envEv.Text)
	}
	if parts[1] != "" || parts[2] != "" || parts[3] != "" || parts[4] != "" {
		t.Fatalf("expected outer CLAUDE* vars stripped, got %q", parts[1:5])
	}
	if parts[5] != "1" || parts[6] != "tok-sidecar" || parts[7] != "conv-tui-1" || parts[8] != "sig-tui-1" {
		t.Fatalf("unexpected injected child vars: %q", parts[5:9])
	}
	if parts[9] != parts[10] {
		t.Fatalf("expected child Setpgid=true (pid==pgid), got pid=%s pgid=%s", parts[9], parts[10])
	}

	// Test streaming turn + usage.
	if err := sess.SendUserMessage(ctx, "stream-turn"); err != nil {
		t.Fatalf("SendUserMessage(stream-turn): %v", err)
	}
	resEv := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "result" && ev.Text == "Hello world!"
	})
	if resEv.Usage == nil || resEv.Usage.InputTokens != 100 || resEv.Usage.OutputTokens != 25 || resEv.TotalCostUSD != 0.012 {
		t.Fatalf("unexpected result usage/cost: %+v", resEv)
	}

	// Test can_use_tool + RespondControl echoing original input map when UpdatedInput == nil.
	if err := sess.SendUserMessage(ctx, "ask-tool"); err != nil {
		t.Fatalf("SendUserMessage(ask-tool): %v", err)
	}
	ctrlEv := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "control_request" && ev.Subtype == "can_use_tool"
	})
	if ctrlEv.RequestID != "ctrl-bash-1" || ctrlEv.ToolName != "Bash" || ctrlEv.ToolInput["command"] != "echo hello" {
		t.Fatalf("unexpected control_request: %+v", ctrlEv)
	}
	if err := sess.RespondControl(ctrlEv.RequestID, ControlDecision{Behavior: "allow"}); err != nil {
		t.Fatalf("RespondControl(allow): %v", err)
	}
	ackEv := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "assistant" && strings.HasPrefix(ev.Text, "CTRL_ACK|")
	})
	if ackEv.Text != "CTRL_ACK|ctrl-bash-1|allow|echo hello|" {
		t.Fatalf("expected echoed updatedInput command, got %q", ackEv.Text)
	}

	// Test RespondControl deny.
	if err := sess.SendUserMessage(ctx, "ask-tool"); err != nil {
		t.Fatalf("SendUserMessage(ask-tool 2): %v", err)
	}
	ctrlEv2 := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "control_request" && ev.Subtype == "can_use_tool"
	})
	if err := sess.RespondControl(ctrlEv2.RequestID, ControlDecision{Behavior: "deny", Message: "nope"}); err != nil {
		t.Fatalf("RespondControl(deny): %v", err)
	}
	ackEv2 := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "assistant" && strings.HasPrefix(ev.Text, "CTRL_ACK|")
	})
	if ackEv2.Text != "CTRL_ACK|ctrl-bash-1|deny||nope" {
		t.Fatalf("expected deny ack, got %q", ackEv2.Text)
	}

	// Test SetModel & SetPermissionMode.
	setCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := sess.SetModel(setCtx, "sonnet"); err != nil {
		t.Fatalf("SetModel: %v", err)
	}
	setEv1 := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "system" && ev.Subtype == "mode_updated" && strings.Contains(ev.Text, "set_model")
	})
	if !strings.Contains(setEv1.Text, "sonnet") {
		t.Fatalf("unexpected set_model event: %+v", setEv1)
	}
	if err := sess.SetPermissionMode(setCtx, "acceptEdits"); err != nil {
		t.Fatalf("SetPermissionMode: %v", err)
	}
	setEv2 := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "system" && ev.Subtype == "mode_updated" && strings.Contains(ev.Text, "set_permission_mode")
	})
	if !strings.Contains(setEv2.Text, "acceptEdits") {
		t.Fatalf("unexpected set_permission_mode event: %+v", setEv2)
	}

	// Verify SetPermissionMode rejects bypassPermissions as root.
	sess.geteuid = func() int { return 0 }
	if err := sess.SetPermissionMode(setCtx, "bypassPermissions"); !errors.Is(err, ErrRootBypassDisallowed) {
		t.Fatalf("expected ErrRootBypassDisallowed in SetPermissionMode, got %v", err)
	}
	sess.geteuid = os.Geteuid

	if !strings.Contains(sess.StderrTail(), "fake-claude booted") {
		t.Fatalf("expected stderr tail to capture output, got %q", sess.StderrTail())
	}

	if err := sess.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Idempotent Close().
	if err := sess.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	<-sess.Done()
}

func TestBidiSession_InterruptSIGINTEscalationAndSIGKILLClose(t *testing.T) {
	stubBin := buildFakeClaudeStub(t)
	ctx := context.Background()

	// 1. Interrupt fallback to SIGINT -pgid when control_request interrupt is ignored.
	sess, err := StartBidiSession(ctx, BidiConfig{
		Binary:           stubBin,
		InterruptTimeout: 120 * time.Millisecond,
		ShutdownGrace:    300 * time.Millisecond,
		ExtraEnv:         map[string]string{"FAKE_CLAUDE_MODE": "ignore_interrupt"},
	})
	if err != nil {
		t.Fatalf("StartBidiSession: %v", err)
	}
	_ = waitEvent(t, sess.Events(), func(ev TurnEvent) bool { return ev.Type == "system" && ev.Subtype == "init" })

	if err := sess.Interrupt(ctx); err != nil {
		t.Fatalf("Interrupt: %v", err)
	}
	sigEv := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "system" && ev.Subtype == "signal_received"
	})
	if sigEv.Text != syscall.SIGINT.String() {
		t.Fatalf("expected SIGINT fallback, got %q", sigEv.Text)
	}
	_ = sess.Close()
	<-sess.Done()

	// 2. Close() SIGTERM -> SIGKILL -pgid escalation on SIGTERM-ignoring process.
	sess2, err := StartBidiSession(ctx, BidiConfig{
		Binary:        stubBin,
		ShutdownGrace: 150 * time.Millisecond,
		ExtraEnv:      map[string]string{"FAKE_CLAUDE_MODE": "ignore_sigterm"},
	})
	if err != nil {
		t.Fatalf("StartBidiSession(ignore_sigterm): %v", err)
	}
	_ = waitEvent(t, sess2.Events(), func(ev TurnEvent) bool { return ev.Type == "system" && ev.Subtype == "init" })

	start := time.Now()
	if err := sess2.Close(); err != nil {
		t.Fatalf("Close(ignore_sigterm): %v", err)
	}
	<-sess2.Done()
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("Close took too long (%v) on SIGTERM-ignoring child", elapsed)
	}
	if !strings.Contains(sess2.StderrTail(), "stub stderr line 1") {
		t.Fatalf("expected stderr tail from ignore_sigterm stub, got %q", sess2.StderrTail())
	}
	// Err() should be nil after intentional Close().
	if err := sess2.Err(); err != nil {
		t.Fatalf("expected nil Err() after intentional Close, got %v", err)
	}
}

func TestStreamParser_ToolInputDeltaResultAndRateLimit(t *testing.T) {
	p := newClaudeStreamParser()

	// Failed nectere MCP server reported in system init.
	evs, _ := p.parseLine([]byte(`{"type":"system","subtype":"init","mcp_servers":[{"name":"nectere","status":"failed"}]}`))
	if len(evs) != 1 || !evs[0].IsError || evs[0].FailedMCPServer != "nectere" {
		t.Fatalf("expected failed nectere MCP server event, got %+v", evs)
	}

	// Stream tool_use with input_json_delta.
	p.parseLine([]byte(`{"type":"stream_event","event":{"type":"message_start","message":{"id":"m1","model":"claude-opus-4-6"}}}`))
	evs, _ = p.parseLine([]byte(`{"type":"stream_event","event":{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"call-1","name":"Edit","input":{}}}}`))
	if len(evs) != 1 || evs[0].Type != "tool_call" || evs[0].CallID != "call-1" || evs[0].ToolName != "Edit" {
		t.Fatalf("unexpected tool_call start: %+v", evs)
	}
	p.parseLine([]byte(`{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"file_path\":\"/tmp/a.go\""}}}`))
	p.parseLine([]byte(`{"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":",\"old_string\":\"a\"}"}}}`))
	evs, _ = p.parseLine([]byte(`{"type":"stream_event","event":{"type":"content_block_stop","index":0}}`))
	if len(evs) != 1 || evs[0].Subtype != "input_ready" || evs[0].ToolInput["file_path"] != "/tmp/a.go" {
		t.Fatalf("expected parsed input_ready ToolInput, got %+v", evs)
	}

	// User tool_result.
	evs, _ = p.parseLine([]byte(`{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":"ok","is_error":false}]}}`))
	if len(evs) != 1 || evs[0].Type != "tool_result" || evs[0].CallID != "call-1" || evs[0].Text != "ok" {
		t.Fatalf("unexpected tool_result: %+v", evs)
	}

	// Rate limit event (allowed_warning ignored, rejected emitted).
	if evs, _ = p.parseLine([]byte(`{"type":"rate_limit_event","rate_limit_info":{"status":"allowed"}}`)); len(evs) != 0 {
		t.Fatalf("expected allowed rate_limit_event ignored, got %+v", evs)
	}
	evs, _ = p.parseLine([]byte(`{"type":"rate_limit_event","rate_limit_info":{"status":"rejected","rateLimitType":"five_hour"}}`))
	if len(evs) != 1 || evs[0].Type != "rate_limit" || !evs[0].IsRateLimit || !evs[0].IsError {
		t.Fatalf("expected rate_limit error event, got %+v", evs)
	}
}

func TestBidiSession_AutoRepliesErrorOnUnhandledControlRequest(t *testing.T) {
	stubBin := buildFakeClaudeStub(t)
	ctx := context.Background()

	sess, err := StartBidiSession(ctx, BidiConfig{
		Binary:        stubBin,
		SessionID:     "sess-ctrl-err",
		ShutdownGrace: 300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("StartBidiSession: %v", err)
	}
	defer func() { _ = sess.Close() }()

	_ = waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "system" && ev.Subtype == "init"
	})

	// 1. Named unsupported subtype ("hook_callback").
	if err := sess.SendUserMessage(ctx, "ask-unsupported-control"); err != nil {
		t.Fatalf("SendUserMessage(ask-unsupported-control): %v", err)
	}
	errEv := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "assistant" && strings.HasPrefix(ev.Text, "CTRL_ERR|")
	})
	if !strings.HasPrefix(errEv.Text, "CTRL_ERR|ctrl-hook-1|error|") || !strings.Contains(errEv.Text, "hook_callback") {
		t.Fatalf("unexpected CTRL_ERR response: %q", errEv.Text)
	}
	_ = waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "result" && ev.Text == "handled-error-ctrl-hook-1"
	})

	// 2. Empty/missing subtype.
	if err := sess.SendUserMessage(ctx, "ask-empty-control"); err != nil {
		t.Fatalf("SendUserMessage(ask-empty-control): %v", err)
	}
	errEv2 := waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "assistant" && strings.HasPrefix(ev.Text, "CTRL_ERR|ctrl-empty-1|")
	})
	if !strings.HasPrefix(errEv2.Text, "CTRL_ERR|ctrl-empty-1|error|") {
		t.Fatalf("unexpected CTRL_ERR response for empty subtype: %q", errEv2.Text)
	}
	_ = waitEvent(t, sess.Events(), func(ev TurnEvent) bool {
		return ev.Type == "result" && ev.Text == "handled-error-ctrl-empty-1"
	})

	// Verify pendingControls did not leak entries for unsupported control_request frames.
	sess.pendingMu.Lock()
	leaked := len(sess.pendingControls)
	sess.pendingMu.Unlock()
	if leaked != 0 {
		t.Fatalf("expected 0 pendingControls entries, got %d", leaked)
	}

	if err := sess.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	<-sess.Done()
}
