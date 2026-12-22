package main

import (
	"go/parser"
	"go/token"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func TestTurnLoopHooks_PreInvocationBypassAndDisabledFastPath(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	convID := "conv-tl-bypass"

	var (
		mu   sync.Mutex
		reqs []capturedHookReq
	)
	port, _, _ := startCustomHookListener(t, func(path, token string, body map[string]any) (int, map[string]any) {
		mu.Lock()
		reqs = append(reqs, capturedHookReq{Path: path, Token: token, Body: body})
		mu.Unlock()
		return 200, map[string]any{}
	})
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: "tok-tl-bypass", PID: os.Getpid()})

	// 1. Disabled TurnLoop (TurnLoopActive=false) + caught-up board -> zero HTTP fast path (<10ms).
	caughtUpDisabled := activeconv.Meta{
		SwarmID: "swm-tl", MemberName: "@coordinator", Role: "coordinator", Status: "active",
		BoardSeq: 12, LastSeenSeq: 12, TurnLoopActive: false,
	}
	hookReq(t, shouldSkipPreInvocation(caughtUpDisabled), "expected skip when TurnLoopActive=false and caught up")
	hookReq(t, shouldSkipPreInvocationContextOnly(caughtUpDisabled), "expected context-only skip when caught up")
	hookReq(t, activeconv.WriteConvMeta(baseDir, convID, caughtUpDisabled) == nil, "WriteConvMeta disabled")

	start := time.Now()
	out := handleHook("pre-invocation", hookInput{ConversationID: convID, InvocationNum: 1})
	elapsed := time.Since(start)
	hookReq(t, len(out) == 0, "expected {} when disabled & caught up, got %v", out)
	hookReq(t, elapsed < 50*time.Millisecond, "fast path too slow: %v", elapsed)
	mu.Lock()
	hookReq(t, len(reqs) == 0, "expected 0 HTTP hits when TurnLoopActive=false and caught up, got %d", len(reqs))
	mu.Unlock()

	// 2. Active TurnLoop (TurnLoopActive=true) + caught-up board -> pre-invocation bypasses skip,
	// while context-only skip remains true so PreToolUse / PostToolUseFailure do not emit bogus pre_turn.
	caughtUpActive := caughtUpDisabled
	caughtUpActive.TurnLoopActive = true
	hookReq(t, !shouldSkipPreInvocation(caughtUpActive), "expected TurnLoopActive=true to bypass pre-invocation skip")
	hookReq(t, shouldSkipPreInvocationContextOnly(caughtUpActive), "context-only skip must stay true when caught up")
	hookReq(t, activeconv.WriteConvMeta(baseDir, convID, caughtUpActive) == nil, "WriteConvMeta active")

	_ = handleHook("pre-invocation", hookInput{ConversationID: convID, InvocationNum: 2})
	mu.Lock()
	hookReq(t, len(reqs) == 1 && reqs[0].Path == "/api/hooks/pre-invocation", "expected 1 pre-invocation POST when TurnLoopActive=true, got %+v", reqs)
	hookReq(t, reqs[0].Body["host"] == hookFormatAntigravity, "expected host=%q, got %v", hookFormatAntigravity, reqs[0].Body["host"])
	hookReq(t, reqs[0].Body["contextOnly"] == nil || reqs[0].Body["contextOnly"] == false, "expected contextOnly unset/false, got %v", reqs[0].Body["contextOnly"])
	mu.Unlock()
}

func TestTurnLoopHooks_AllHostsFailureAbortPrivacyAndBearerBypass(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	t.Setenv("CLAUDE_PLUGIN_DATA", baseDir)
	t.Setenv("CODEX_HOME", baseDir)
	t.Setenv("NECTERE_DATA_DIR", baseDir)
	wsDir := t.TempDir()

	var (
		mu   sync.Mutex
		reqs []capturedHookReq
	)
	resetReqs := func() {
		mu.Lock()
		reqs = nil
		mu.Unlock()
	}
	snapReqs := func() []capturedHookReq {
		mu.Lock()
		defer mu.Unlock()
		out := make([]capturedHookReq, len(reqs))
		copy(out, reqs)
		return out
	}

	const tok = "tok-hosts-turnloop"
	port, _, _ := startCustomHookListener(t, func(path, token string, body map[string]any) (int, map[string]any) {
		mu.Lock()
		reqs = append(reqs, capturedHookReq{Path: path, Token: token, Body: body})
		mu.Unlock()
		return 200, map[string]any{"ok": true}
	})
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: tok, PID: os.Getpid()})
	// Also publish runtime.json under CODEX_HOME/plugin_data/nectere & agent-plugins paths if needed.
	codexRt := filepath.Join(baseDir, "runtime.json")
	if codexRt != rtPath {
		writeRuntimeJSON(t, codexRt, activeconv.RuntimeInfo{Port: port, Token: tok, PID: os.Getpid()})
	}

	convID := "conv-hosts-active"
	hookReq(t, activeconv.WriteConvMeta(baseDir, convID, activeconv.Meta{
		SwarmID: "swm-hosts", MemberName: "@coordinator", Role: "coordinator", Status: "active",
		BoardSeq: 9, LastSeenSeq: 9, TurnLoopActive: true,
	}) == nil, "WriteConvMeta")

	const secretPrompt = "TOP_SECRET_USER_PROMPT_CANARY"
	const secretPath = "/var/private/id_rsa_canary"

	// 1. Claude: UserPromptSubmit bypasses skip, PostToolUseFailure posts ONLY privacy-safe /api/hooks/turn-event (NO pre-invocation!).
	resetReqs()
	_, code := handleHookWithFormatAndExit(hookFormatClaude, "UserPromptSubmit", []byte(`{"session_id":"`+convID+`","cwd":"`+wsDir+`","prompt":"`+secretPrompt+`","generation_id":"g-c1","hook_event_name":"UserPromptSubmit"}`))
	hookReq(t, code == 0, "claude UserPromptSubmit exit=%d", code)
	_, code = handleHookWithFormatAndExit(hookFormatClaude, "PostToolUseFailure", []byte(`{"session_id":"`+convID+`","cwd":"`+wsDir+`","tool_name":"Bash","tool_use_id":"tu-c1","generation_id":"g-c1","error":"request timed out reading `+secretPath+`"}`))
	hookReq(t, code == 0, "claude PostToolUseFailure exit=%d", code)

	got := snapReqs()
	hookReq(t, len(got) == 2, "expected 2 Claude requests (pre-invocation + turn-event, no bogus context pre-inv), got %+v", got)
	hookReq(t, got[0].Path == "/api/hooks/pre-invocation" && got[0].Body["host"] == hookFormatClaude, "claude req[0]=%+v", got[0])
	hookReq(t, got[1].Path == "/api/hooks/turn-event" && got[1].Token == tok, "claude req[1]=%+v", got[1])
	hookReq(t, got[1].Body["host"] == hookFormatClaude && got[1].Body["event"] == "post_tool_use_failure" &&
		got[1].Body["event_seq"] == "tu-c1" && got[1].Body["error_class"] == "timeout", "claude turn-event body=%+v", got[1].Body)
	for _, forbidden := range []string{secretPrompt, secretPath} {
		for _, r := range got {
			for k, v := range r.Body {
				if s, ok := v.(string); ok && strings.Contains(s, forbidden) {
					t.Fatalf("privacy leak: %q appeared in %s field %q", forbidden, r.Path, k)
				}
			}
		}
	}

	// Stray Claude NECTERE_WORKER_BEARER=1 without worker credentials must NOT suppress turn-event.
	resetReqs()
	t.Setenv("NECTERE_WORKER_BEARER", "1")
	t.Setenv(activeconv.EnvExecToken, "")
	t.Setenv(activeconv.EnvExecConvID, "")
	t.Setenv("NECTERE_CONV_SIG", "")
	t.Setenv("NECTERE_WORKER_CONV_ID", "")
	_, code = handleHookWithFormatAndExit(hookFormatClaude, "PostToolUseFailure", []byte(`{"session_id":"`+convID+`","tool_use_id":"tu-wb-stray","error":"boom"}`))
	hookReq(t, code == 0 && len(snapReqs()) == 1, "stray NECTERE_WORKER_BEARER=1 without credentials must still emit turn-event, got %+v", snapReqs())

	// Claude NECTERE_WORKER_BEARER=1 + NECTERE_EXEC_TOKEN -> 0 HTTP requests (never duplicates driver stream).
	resetReqs()
	t.Setenv(activeconv.EnvExecToken, "nexexec1.test")
	_, code = handleHookWithFormatAndExit(hookFormatClaude, "PostToolUseFailure", []byte(`{"session_id":"`+convID+`","tool_use_id":"tu-wb","error":"boom"}`))
	hookReq(t, code == 0 && len(snapReqs()) == 0, "expected 0 HTTP hits under NECTERE_WORKER_BEARER=1 + NECTERE_EXEC_TOKEN, got %+v", snapReqs())
	t.Setenv(activeconv.EnvExecToken, "")
	t.Setenv("NECTERE_WORKER_BEARER", "")

	// 2. Cursor: beforeSubmitPrompt emits pre-invocation; preToolUse does NOT emit bogus pre-invocation; postToolUseFailure emits turn-event.
	resetReqs()
	_, code = handleHookWithFormatAndExit(hookFormatCursor, "beforeSubmitPrompt", []byte(`{"conversation_id":"`+convID+`","workspace_roots":["`+wsDir+`"],"generation_id":"g-cur-1","prompt":"`+secretPrompt+`"}`))
	hookReq(t, code == 0, "cursor beforeSubmitPrompt exit=%d", code)
	_, code = handleHookWithFormatAndExit(hookFormatCursor, "preToolUse", []byte(`{"conversation_id":"`+convID+`","workspace_roots":["`+wsDir+`"],"tool_name":"Read","tool_input":{"path":"a.go"}}`))
	hookReq(t, code == 0, "cursor preToolUse exit=%d", code)
	_, code = handleHookWithFormatAndExit(hookFormatCursor, "postToolUseFailure", []byte(`{"conversation_id":"`+convID+`","workspace_roots":["`+wsDir+`"],"generation_id":"g-cur-1","tool_use_id":"tu-cur-1","failure_type":"permission","error_message":"denied `+secretPath+`"}`))
	hookReq(t, code == 0, "cursor postToolUseFailure exit=%d", code)

	got = snapReqs()
	hookReq(t, len(got) == 2, "expected 2 Cursor requests (beforeSubmitPrompt + postToolUseFailure; preToolUse must not hit pre-invocation), got %+v", got)
	hookReq(t, got[0].Path == "/api/hooks/pre-invocation" && got[0].Body["host"] == hookFormatCursor, "cursor req[0]=%+v", got[0])
	hookReq(t, got[1].Path == "/api/hooks/turn-event" && got[1].Body["host"] == hookFormatCursor &&
		got[1].Body["event"] == "post_tool_use_failure" && got[1].Body["error_class"] == "permission_denied", "cursor req[1]=%+v", got[1])

	// 3. OpenCode: post-tool-use-failure, post-tool-use status=error, session-error, message-aborted, and worker bearer bypass.
	resetReqs()
	_, _ = handleHookWithFormatAndExit(hookFormatOpenCode, "post-tool-use-failure", []byte(`{"session_id":"`+convID+`","tool_use_id":"tu-oc-1","error":"429 rate limit exceeded"}`))
	_, _ = handleHookWithFormatAndExit(hookFormatOpenCode, "post-tool-use", []byte(`{"session_id":"`+convID+`","tool_use_id":"tu-oc-2","status":"error","error":"mcp transport failed"}`))
	_, _ = handleHookWithFormatAndExit(hookFormatOpenCode, "session-error", []byte(`{"session_id":"`+convID+`","generation_id":"g-oc-err","error":"connection reset"}`))
	_, _ = handleHookWithFormatAndExit(hookFormatOpenCode, "message-aborted", []byte(`{"session_id":"`+convID+`","generation_id":"g-oc-abort"}`))
	got = snapReqs()
	hookReq(t, len(got) == 4, "expected 4 OpenCode turn-event requests, got %+v", got)
	hookReq(t, got[0].Body["event"] == "post_tool_use_failure" && got[0].Body["error_class"] == "rate_limit", "oc[0]=%+v", got[0].Body)
	hookReq(t, got[1].Body["event"] == "post_tool_use_failure" && got[1].Body["error_class"] == "mcp_error", "oc[1]=%+v", got[1].Body)
	hookReq(t, got[2].Body["event"] == "session_error" && got[2].Body["error_class"] == "network_error", "oc[2]=%+v", got[2].Body)
	hookReq(t, got[3].Body["event"] == "message_aborted" && got[3].Body["error_class"] == "canceled", "oc[3]=%+v", got[3].Body)

	resetReqs()
	t.Setenv("NECTERE_WORKER_BEARER", "1")
	_, _ = handleHookWithFormatAndExit(hookFormatOpenCode, "session-error", []byte(`{"session_id":"`+convID+`","error":"boom"}`))
	hookReq(t, len(snapReqs()) == 0, "expected 0 OpenCode hits under NECTERE_WORKER_BEARER=1")
	t.Setenv("NECTERE_WORKER_BEARER", "")

	// 4. Codex: UserPromptSubmit preserves turn_id; PostToolUse with error emits turn-event.
	resetReqs()
	_, _ = handleHookWithFormatAndExit(hookFormatCodex, "UserPromptSubmit", []byte(`{"session_id":"`+convID+`","cwd":"`+wsDir+`","turn_id":"codex-t1","prompt":"`+secretPrompt+`"}`))
	_, _ = handleHookWithFormatAndExit(hookFormatCodex, "PostToolUse", []byte(`{"session_id":"`+convID+`","cwd":"`+wsDir+`","turn_id":"codex-t1","tool_name":"shell","tool_use_id":"tu-cx-1","tool_response":{"isError":true,"error":"permission denied `+secretPath+`"}}`))
	got = snapReqs()
	hookReq(t, len(got) == 2, "expected 2 Codex requests, got %+v", got)
	hookReq(t, got[0].Path == "/api/hooks/pre-invocation" && got[0].Body["host"] == hookFormatCodex && got[0].Body["logicalTurnId"] == "codex-t1", "codex[0]=%+v", got[0])
	hookReq(t, got[1].Path == "/api/hooks/turn-event" && got[1].Body["host"] == hookFormatCodex &&
		got[1].Body["event"] == "post_tool_use" && got[1].Body["is_error"] == true && got[1].Body["error_class"] == "permission_denied", "codex[1]=%+v", got[1])

	// 5. AgentPlugins: PostToolUse with isError emits portable turn-event with host="".
	apDir := t.TempDir()
	t.Setenv("NECTERE_DATA_DIR", apDir)
	writeRuntimeJSON(t, filepath.Join(apDir, "runtime.json"), activeconv.RuntimeInfo{
		Port: port, Token: tok, PID: os.Getpid(), Host: "agent-plugins",
	})
	resetReqs()
	apOut, err := handleAgentPluginsHook("PostToolUse", []byte(`{"hook_event_name":"PostToolUse","session_id":"`+convID+`","cwd":"`+wsDir+`","tool_name":"shell","tool_use_id":"tu-ap-1","tool_result":{"isError":true}}`))
	hookReq(t, err == nil && apOut == nil, "agent-plugins error PostToolUse: out=%v err=%v", apOut, err)
	got = snapReqs()
	hookReq(t, len(got) == 1 && got[0].Path == "/api/hooks/turn-event" &&
		got[0].Body["event"] == "post_tool_use" && got[0].Body["is_error"] == true && got[0].Body["event_seq"] == "tu-ap-1", "agent-plugins=%+v", got)
}

func TestTurnLoopHooks_SidecarUnavailableFailOpenBounded(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	t.Setenv("CLAUDE_PLUGIN_DATA", baseDir)
	t.Setenv("NECTERE_DATA_DIR", baseDir)

	// Allocate then immediately close a loopback port so TCP connect fails fast (connection refused).
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	hookReq(t, err == nil, "listen: %v", err)
	closedPort := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: closedPort, Token: "tok-down", PID: os.Getpid()})
	convID := "conv-sidecar-down"
	hookReq(t, activeconv.WriteConvMeta(baseDir, convID, activeconv.Meta{
		SwarmID: "swm-down", MemberName: "@coordinator", Role: "coordinator", Status: "active",
		BoardSeq: 1, LastSeenSeq: 1, TurnLoopActive: true,
	}) == nil, "WriteConvMeta")

	start := time.Now()
	out, code := handleHookWithFormatAndExit(hookFormatClaude, "PostToolUseFailure", []byte(`{"session_id":"`+convID+`","tool_use_id":"tu-down","error":"timeout"}`))
	elapsed := time.Since(start)
	hookReq(t, code == 0 && len(out) == 0, "expected fail-open {}, exit=0; got out=%v code=%d", out, code)
	hookReq(t, elapsed < 250*time.Millisecond, "fail-open exceeded bound: %v", elapsed)
}

func TestTurnLoopHooks_ZeroForbiddenImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	hookReq(t, err == nil, "ReadDir: %v", err)
	fset := token.NewFileSet()
	for _, ent := range entries {
		name := ent.Name()
		if ent.IsDir() || !strings.HasSuffix(name, ".go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.ImportsOnly)
		hookReq(t, err == nil, "ParseFile(%s): %v", name, err)
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if p == "net/http" || strings.Contains(p, "internal/swarm") || strings.Contains(p, "modernc.org/sqlite") || strings.Contains(p, "sqlite") {
				t.Fatalf("cmd/nectere-hook/%s MUST NOT import forbidden package %q", name, p)
			}
		}
	}
}
