package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"go/parser"
	"go/token"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

type capturedHookReq struct {
	Path  string
	Token string
	Body  map[string]any
}

func startCustomHookListener(t *testing.T, fn func(path, token string, body map[string]any) (int, map[string]any)) (int, *[]capturedHookReq, *sync.Mutex) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var mu sync.Mutex
	var reqs []capturedHookReq
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				r := bufio.NewReader(conn)
				reqLine, _ := r.ReadString('\n')
				parts := strings.Fields(reqLine)
				reqPath := ""
				if len(parts) >= 2 {
					reqPath = parts[1]
				}
				var token string
				contentLen := 0
				for {
					line, err := r.ReadString('\n')
					if err != nil || line == "\r\n" || line == "\n" {
						break
					}
					if k, v, ok := strings.Cut(line, ":"); ok {
						switch strings.ToLower(strings.TrimSpace(k)) {
						case "x-sidecar-token":
							token = strings.TrimSpace(v)
						case "content-length":
							contentLen, _ = strconv.Atoi(strings.TrimSpace(v))
						}
					}
				}
				var bodyMap map[string]any
				if contentLen > 0 {
					buf := make([]byte, contentLen)
					_, _ = io.ReadFull(r, buf)
					_ = json.Unmarshal(buf, &bodyMap)
				}
				mu.Lock()
				reqs = append(reqs, capturedHookReq{Path: reqPath, Token: token, Body: bodyMap})
				mu.Unlock()
				status, resp := fn(reqPath, token, bodyMap)
				if status == 0 {
					status = 200
				}
				if resp == nil {
					resp = map[string]any{}
				}
				respBytes, _ := json.Marshal(resp)
				_, _ = conn.Write([]byte("HTTP/1.0 " + strconv.Itoa(status) + " OK\r\nContent-Type: application/json\r\n\r\n"))
				_, _ = conn.Write(respBytes)
			}(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().(*net.TCPAddr).Port, &reqs, &mu
}

func TestCursorHookCLIAndDetectFormat(t *testing.T) {
	clearHostDetectEnv(t)
	t.Setenv("NECTERE_HOOK_FORMAT", "cursor")
	fmtFlag, ev, _, ver := parseHookCLI([]string{"beforeSubmitPrompt"})
	hookReq(t, !ver && fmtFlag == hookFormatCursor && ev == "before-submit-prompt", "env format got (%q,%q)", fmtFlag, ev)

	t.Setenv("NECTERE_HOOK_FORMAT", "")
	for _, tc := range []struct {
		cli  string
		want string
	}{
		{"sessionStart", "session-start"},
		{"session-start", "session-start"},
		{"beforeSubmitPrompt", "before-submit-prompt"},
		{"before-submit-prompt", "before-submit-prompt"},
		{"preToolUse", "pre-tool-use"},
		{"beforeMCPExecution", "before-mcp-execution"},
		{"before-mcp-execution", "before-mcp-execution"},
		{"postToolUse", "post-tool-use"},
		{"afterFileEdit", "after-file-edit"},
		{"after-file-edit", "after-file-edit"},
		{"postToolUseFailure", "post-tool-use-failure"},
		{"post-tool-use-failure", "post-tool-use-failure"},
		{"stop", "stop"},
		{"afterMCPExecution", "after-mcp-execution"},
		{"after-mcp-execution", "after-mcp-execution"},
	} {
		f, gotEv, _, _ := parseHookCLI([]string{"--format=cursor", tc.cli})
		hookReq(t, f == hookFormatCursor && gotEv == tc.want, "cli %q -> (%q,%q) want %q", tc.cli, f, gotEv, tc.want)
	}

	// Cursor-unique keys must win even if session_id/tool_name are also present.
	for _, key := range []string{"workspace_roots", "generation_id", "loop_count", "tool_output", "cursor_version"} {
		payload := map[string]any{"session_id": "s1", "tool_name": "Write", key: "val"}
		if key == "workspace_roots" {
			payload[key] = []string{"/tmp/ws"}
		} else if key == "loop_count" {
			payload[key] = 2
		}
		raw, _ := json.Marshal(payload)
		hookReq(t, detectHookFormat(hookFormatAuto, raw) == hookFormatCursor, "expected cursor for key %s", key)
	}

	rawEventOnly := []byte(`{"conversation_id":"c1","hook_event_name":"beforeMCPExecution"}`)
	hookReq(t, detectHookFormat(hookFormatAuto, rawEventOnly) == hookFormatCursor, "expected cursor for unique hook_event_name")

	// Ensure Codex and Antigravity detection remain intact.
	hookReq(t, detectHookFormat(hookFormatAuto, []byte(`{"session_id":"c1","tool_name":"Bash","cwd":"/tmp"}`)) == hookFormatCodex, "codex intact")
	hookReq(t, detectHookFormat(hookFormatAuto, []byte(`{"conversationId":"c1","toolCall":{"name":"Edit"}}`)) == hookFormatAntigravity, "antigravity intact")
}

func TestCursorPreToolUse_HMACAndFallbackTicketAndDeny(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	wsDir := t.TempDir()
	convID := "cursor-conv-1"
	rootConvID := "cursor-root-1"
	hmacSecret := "test-hmac-secret-123"
	sidecarToken := "test-sidecar-token-abc"

	denyNext := false
	port, reqs, mu := startCustomHookListener(t, func(path, token string, body map[string]any) (int, map[string]any) {
		switch path {
		case "/api/hooks/cursor-pre-tool":
			if denyNext {
				return 200, map[string]any{"permission": "deny", "agent_message": "Path lease violation"}
			}
			return 200, map[string]any{"ok": true}
		case "/api/hooks/pre-invocation":
			return 200, map[string]any{
				"hookSpecificOutput": map[string]any{
					"additionalContext": "Unread board #4 from @coordinator",
				},
			}
		default:
			return 200, map[string]any{}
		}
	})

	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{
		Port:    port,
		Token:   sidecarToken,
		HMACKey: hmacSecret,
		PID:     os.Getpid(),
	})
	if err := activeconv.WriteConvMeta(baseDir, convID, activeconv.Meta{
		SwarmID:          "swm-cursor-1",
		MemberName:       "@w1",
		BoardSeq:         4,
		LastSeenSeq:      1,
		HasPendingAction: true,
	}); err != nil {
		t.Fatalf("WriteConvMeta: %v", err)
	}
	appendCursorAdvisory(convID, "Peer @w2 edited foo.go")

	raw := []byte(`{
		"conversation_id": "` + convID + `",
		"root_conversation_id": "` + rootConvID + `",
		"generation_id": "gen-7",
		"cursor_version": "0.50.0",
		"workspace_roots": ["` + wsDir + `"],
		"hook_event_name": "preToolUse",
		"tool_name": "MCP:nex_workspace",
		"tool_use_id": "tu-101",
		"step_idx": 3,
		"tool_input": {
			"action": "lock",
			"paths": ["foo.go"],
			"_caller_root_conv_id": "spoofed-root",
			"_caller_conv_id": "spoofed-conv"
		}
	}`)

	out, exitCode := handleHookWithFormatAndExit(hookFormatCursor, "preToolUse", raw)
	hookReq(t, exitCode == 0 && out["permission"] == "allow", "unexpected out=%v code=%d", out, exitCode)

	updated, ok := out["updated_input"].(map[string]any)
	hookReq(t, ok, "missing updated_input: %v", out)
	hookReq(t, updated[activeconv.CallerConvField] == convID, "wrong caller conv: %v", updated)
	hookReq(t, updated[activeconv.CallerRootConvField] == rootConvID, "root conv not overwritten: %v", updated)
	hookReq(t, updated["action"] == "lock", "lost original field: %v", updated)
	wsURIs, _ := updated["workspace_uris"].([]string)
	hookReq(t, len(wsURIs) == 1 && wsURIs[0] == "file://"+wsDir, "expected workspace_uris, got %#v", updated["workspace_uris"])
	gotConv, verified, err := activeconv.VerifyAndStripCaller(hmacSecret, "nex_workspace", cloneAnyMap(updated))
	hookReq(t, err == nil && verified && gotConv == convID, "HMAC verification failed: conv=%q verified=%v err=%v", gotConv, verified, err)

	addCtx, _ := out["additional_context"].(string)
	hookReq(t, strings.Contains(addCtx, "Peer @w2 edited foo.go") && strings.Contains(addCtx, "Unread board #4"), "additional_context=%q", addCtx)

	// Verify fallback ticket POST matches canonical SHA-256 minus _caller_* fields.
	expectedRawHashBytes, _ := json.Marshal(map[string]any{"action": "lock", "paths": []string{"foo.go"}})
	rawSum := sha256.Sum256(expectedRawHashBytes)
	expectedRawHash := hex.EncodeToString(rawSum[:])

	mu.Lock()
	var ticketReq *capturedHookReq
	for i := range *reqs {
		if (*reqs)[i].Path == "/api/hooks/cursor-pre-tool" {
			cp := (*reqs)[i]
			ticketReq = &cp
		}
	}
	mu.Unlock()
	hookReq(t, ticketReq != nil, "expected ticket POST to /api/hooks/cursor-pre-tool, got %v", *reqs)
	hookReq(t, ticketReq.Token == sidecarToken, "wrong token %q", ticketReq.Token)
	hookReq(t, ticketReq.Body["conversation_id"] == convID && ticketReq.Body["tool_name"] == "nex_workspace", "bad ticket body %v", ticketReq.Body)
	hookReq(t, ticketReq.Body["args_sha256"] == expectedRawHash, "hash=%v want=%s", ticketReq.Body["args_sha256"], expectedRawHash)
	hookReq(t, ticketReq.Body["alt_args_sha256"] != "" && ticketReq.Body["alt_args_sha256"] != expectedRawHash, "expected alt_args_sha256 for workspace_uris injection: %v", ticketReq.Body)

	// Second preToolUse should see empty advisory queue after drain.
	hookReq(t, len(drainCursorAdvisories(convID)) == 0, "expected advisories drained")

	// Policy deny -> exit code 2.
	denyNext = true
	denyOut, denyCode := handleHookWithFormatAndExit(hookFormatCursor, "preToolUse", raw)
	hookReq(t, denyCode == 2 && denyOut["permission"] == "deny" && denyOut["agent_message"] == "Path lease violation", "denyOut=%v code=%d", denyOut, denyCode)
}

func TestCursorBeforeMCPExecution_AndLifecycle(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	wsDir := t.TempDir()
	t.Setenv("NECTERE_WORKSPACE_TRACK_SOLO", "1")
	convID := "cursor-conv-2"
	sidecarToken := "tok-2"

	postToolHits := 0
	var paths []string
	denyMCP := false
	port, _, mu := startCustomHookListener(t, func(path, token string, body map[string]any) (int, map[string]any) {
		paths = append(paths, path)
		switch path {
		case "/api/hooks/session-start":
			return 200, map[string]any{
				"hookSpecificOutput": map[string]any{"additionalContext": "Welcome @w1"},
			}
		case "/api/hooks/cursor-pre-tool":
			if denyMCP {
				return 200, map[string]any{"decision": "deny", "reason": "Witness self-review forbidden"}
			}
			return 200, map[string]any{"ok": true}
		case "/api/hooks/post-tool-use":
			postToolHits++
			return 200, map[string]any{"overwriteResult": "File foo.go also touched by @w3"}
		case "/api/hooks/stop":
			return 200, map[string]any{"decision": "continue", "reason": "Review pending task t9"}
		default:
			return 200, map[string]any{}
		}
	})
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: sidecarToken})
	if err := activeconv.WriteConvMeta(baseDir, convID, activeconv.Meta{
		SwarmID:     "swm-cursor-2",
		MemberName:  "@w1",
		BoardSeq:    2,
		LastSeenSeq: 2,
	}); err != nil {
		t.Fatalf("WriteConvMeta: %v", err)
	}

	// 1. sessionStart non-enrolled fast-path vs enrolled
	ssFast, ssFastCode := handleHookWithFormatAndExit(hookFormatCursor, "sessionStart", []byte(`{"conversation_id":"nonexistent","workspace_roots":["/no/such"]}`))
	hookReq(t, ssFastCode == 0 && len(ssFast) == 0, "expected fast-path {}, got %v", ssFast)

	ssOut, _ := handleHookWithFormatAndExit(hookFormatCursor, "sessionStart", []byte(`{"conversation_id":"`+convID+`","workspace_roots":["`+wsDir+`"]}`))
	hookReq(t, ssOut["additional_context"] == "Welcome @w1", "ssOut=%v", ssOut)

	// 2. beforeSubmitPrompt -> gate-only {"continue": true}
	bspOut, bspCode := handleHookWithFormatAndExit(hookFormatCursor, "beforeSubmitPrompt", []byte(`{"conversation_id":"`+convID+`","prompt":"do work"}`))
	hookReq(t, bspCode == 0 && bspOut["continue"] == true && len(bspOut) == 1, "bspOut=%v", bspOut)

	// 3. beforeMCPExecution with JSON string tool_input -> no updated_input, posts ticket, exits 2 on deny
	mcpRaw := []byte(`{
		"conversation_id": "` + convID + `",
		"generation_id": "g-1",
		"mcp_server_name": "nectere",
		"tool_name": "nex_board_post",
		"tool_input": "{\"text\":\"hello\",\"channel\":\"#contracts\"}"
	}`)
	mcpOut, mcpCode := handleHookWithFormatAndExit(hookFormatCursor, "beforeMCPExecution", mcpRaw)
	hookReq(t, mcpCode == 0 && mcpOut["permission"] == "allow" && mcpOut["updated_input"] == nil, "mcpOut=%v", mcpOut)

	denyMCP = true
	mcpDenyOut, mcpDenyCode := handleHookWithFormatAndExit(hookFormatCursor, "beforeMCPExecution", mcpRaw)
	hookReq(t, mcpDenyCode == 2 && mcpDenyOut["permission"] == "deny" && mcpDenyOut["agent_message"] == "Witness self-review forbidden", "mcpDenyOut=%v code=%d", mcpDenyOut, mcpDenyCode)

	// Non-Nectere MCP tool -> fast allow without HTTP call
	otherMCP, otherCode := handleHookWithFormatAndExit(hookFormatCursor, "beforeMCPExecution", []byte(`{"conversation_id":"`+convID+`","mcp_server_name":"github","tool_name":"get_issue"}`))
	hookReq(t, otherCode == 0 && otherMCP["permission"] == "allow", "otherMCP=%v", otherMCP)

	// 4. afterFileEdit + non-MCP postToolUse deduped by tool_use_id; queues advisory
	editPayload := []byte(`{
		"conversation_id": "` + convID + `",
		"workspace_roots": ["` + wsDir + `"],
		"hook_event_name": "postToolUse",
		"tool_name": "Edit",
		"tool_use_id": "tu-edit-99",
		"tool_input": {"file_path": "pkg/a.go"}
	}`)
	nonMCPOut, _ := handleHookWithFormatAndExit(hookFormatCursor, "postToolUse", editPayload)
	hookReq(t, len(nonMCPOut) == 0, "non-MCP postToolUse should return {}, got %v", nonMCPOut)

	afterEditPayload := []byte(`{
		"conversation_id": "` + convID + `",
		"workspace_roots": ["` + wsDir + `"],
		"hook_event_name": "afterFileEdit",
		"tool_use_id": "tu-edit-99",
		"file_path": "` + filepath.Join(wsDir, "pkg/a.go") + `"
	}`)
	afterEditOut, _ := handleHookWithFormatAndExit(hookFormatCursor, "afterFileEdit", afterEditPayload)
	hookReq(t, len(afterEditOut) == 0, "afterFileEdit should return {}, got %v", afterEditOut)

	mu.Lock()
	hits := postToolHits
	mu.Unlock()
	hookReq(t, hits == 1, "expected 1 post-tool-use POST after tool_use_id dedupe, got %d", hits)

	// 5. MCP postToolUse drains advisory into updated_mcp_tool_output
	mcpPTURaw := []byte(`{
		"conversation_id": "` + convID + `",
		"workspace_roots": ["` + wsDir + `"],
		"hook_event_name": "postToolUse",
		"mcp_server_name": "nectere",
		"tool_name": "MCP:nex_board_read",
		"tool_output": "Board ok"
	}`)
	mcpPTUOut, _ := handleHookWithFormatAndExit(hookFormatCursor, "postToolUse", mcpPTURaw)
	updOut, _ := mcpPTUOut["updated_mcp_tool_output"].(string)
	hookReq(t, strings.HasPrefix(updOut, "Board ok\n\n") && strings.Contains(updOut, "File foo.go also touched by @w3"), "mcpPTUOut=%v", mcpPTUOut)

	// 6. postToolUseFailure drains queued advisory into additional_context
	appendCursorAdvisory(convID, "Retry with locked path")
	failOut, failCode := handleHookWithFormatAndExit(hookFormatCursor, "postToolUseFailure", []byte(`{
		"conversation_id": "`+convID+`",
		"workspace_roots": ["`+wsDir+`"],
		"tool_name": "Edit",
		"error_message": "conflict"
	}`))
	hookReq(t, failCode == 0 && failOut["additional_context"] == "Retry with locked path", "failOut=%v", failOut)

	// 7. stop gated on status=="completed" && loop_count < 5
	stopOK, _ := handleHookWithFormatAndExit(hookFormatCursor, "stop", []byte(`{"conversation_id":"`+convID+`","status":"completed","loop_count":4}`))
	hookReq(t, stopOK["followup_message"] == "Review pending task t9", "stopOK=%v", stopOK)

	stopMaxLoop, _ := handleHookWithFormatAndExit(hookFormatCursor, "stop", []byte(`{"conversation_id":"`+convID+`","status":"completed","loop_count":5}`))
	hookReq(t, len(stopMaxLoop) == 0, "loop_count=5 must return {}, got %v", stopMaxLoop)

	stopAborted, _ := handleHookWithFormatAndExit(hookFormatCursor, "stop", []byte(`{"conversation_id":"`+convID+`","status":"aborted","loop_count":1}`))
	hookReq(t, len(stopAborted) == 0, "aborted must return {}, got %v", stopAborted)

	// 8. afterMCPExecution is a no-op
	afterMCP, afterMCPCode := handleHookWithFormatAndExit(hookFormatCursor, "afterMCPExecution", []byte(`{"conversation_id":"`+convID+`","generation_id":"g1"}`))
	hookReq(t, afterMCPCode == 0 && len(afterMCP) == 0, "afterMCPExecution=%v", afterMCP)
}

func TestCursorHook_ZeroExternalImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".go") || strings.HasSuffix(ent.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, ent.Name(), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile %s: %v", ent.Name(), err)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if p == "github.com/WillBeebe/nectere/v2/internal/activeconv" {
				continue
			}
			firstSeg, _, _ := strings.Cut(p, "/")
			if strings.Contains(firstSeg, ".") {
				t.Fatalf("file %s imports forbidden external/internal package %q", ent.Name(), p)
			}
		}
	}
}

func TestHostAliasesRegistration(t *testing.T) {
	hookHostAliasMu.Lock()
	origAliases := make(map[string]string, len(hookHostAliases))
	for k, v := range hookHostAliases {
		origAliases[k] = v
	}
	hookHostAliases = make(map[string]string)
	hookHostAliasMu.Unlock()
	t.Cleanup(func() {
		hookHostAliasMu.Lock()
		hookHostAliases = origAliases
		hookHostAliasMu.Unlock()
	})

	// Built-in aliases normalize cleanly.
	for in, want := range map[string]string{
		"agy":          hookFormatAntigravity,
		"openai-codex": hookFormatCodex,
		"cursor-cli":   hookFormatCursor,
		"cursor-agent": hookFormatCursor,
	} {
		hookReq(t, normalizeHookFormat(in) == want, "normalizeHookFormat(%q) = %q, want %q", in, normalizeHookFormat(in), want)
	}

	// RegisterHostAlias ignores empty, auto, builtin rebind, and cyclic mappings.
	RegisterHostAlias("", hookFormatAntigravity)
	RegisterHostAlias(hookFormatAuto, hookFormatCursor)
	RegisterHostAlias(hookFormatCursor, hookFormatCodex)
	RegisterHostAlias("self-loop", "self-loop")
	hookReq(t, normalizeHookFormat(hookFormatCursor) == hookFormatCursor, "builtin cursor must not be rebound")
	hookReq(t, normalizeHookFormat("self-loop") == "", "self-loop must not register")

	// RegisterHostAliases supports direct + chained overlay aliases.
	RegisterHostAliases(map[string]string{
		"private-host":      hookFormatAntigravity,
		"private-host-next": "private-host",
		"cursor-ent":        "cursor-agent",
	})
	hookReq(t, normalizeHookFormat("PRIVATE-HOST") == hookFormatAntigravity, "private-host alias failed")
	hookReq(t, normalizeHookFormat("private-host-next") == hookFormatAntigravity, "chained alias failed")
	hookReq(t, normalizeHookFormat("cursor-ent") == hookFormatCursor, "cursor-ent alias failed")

	// NECTERE_MODEL_PROFILE_FILE loads host_aliases at startup.
	profilePath := filepath.Join(t.TempDir(), "profile.json")
	profileRaw := `{"name":"acme","host_aliases":{"acme-host":"antigravity","acme-cursor":"cursor"}}`
	hookReq(t, os.WriteFile(profilePath, []byte(profileRaw), 0o600) == nil, "write profile")
	t.Setenv(envModelProfileFile, profilePath)
	registerProfileHostAliasesFromEnv()
	t.Setenv("NECTERE_HOOK_FORMAT", "")
	fmtGot, evtGot, _, _ := parseHookCLI([]string{"--format=acme-cursor", "beforeSubmitPrompt"})
	hookReq(t, fmtGot == hookFormatCursor && evtGot == "before-submit-prompt", "parseHookCLI acme-cursor = (%q,%q)", fmtGot, evtGot)
	hookReq(t, normalizeHookFormat("acme-host") == hookFormatAntigravity, "acme-host profile alias failed")

	// Concurrency safety under -race.
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for range 25 {
				RegisterHostAlias("conc-cursor", hookFormatCursor)
				if got := normalizeHookFormat("conc-cursor"); got != hookFormatCursor {
					t.Errorf("worker %d normalizeHookFormat(conc-cursor) = %q", id, got)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestCursorHooksJSON_PreToolUseNarrowMatcherAndBeforeSubmitPrompt(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "cursor", "hooks", "hooks.json"))
	if err != nil {
		t.Fatalf("read cursor/hooks/hooks.json: %v", err)
	}
	var cfg struct {
		Hooks map[string][]struct {
			Command string `json:"command"`
			Matcher string `json:"matcher"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("unmarshal cursor hooks.json: %v", err)
	}
	hookReq(t, len(cfg.Hooks["beforeSubmitPrompt"]) > 0, "beforeSubmitPrompt hook must remain configured")
	pre := cfg.Hooks["preToolUse"]
	hookReq(t, len(pre) == 1 && pre[0].Matcher != "", "preToolUse must have narrow matcher, got %+v", pre)
	re, err := regexp.Compile("^(?:" + pre[0].Matcher + ")$")
	if err != nil {
		t.Fatalf("invalid preToolUse matcher regex %q: %v", pre[0].Matcher, err)
	}
	for _, skip := range []string{"Read", "Bash", "Shell", "Write", "Edit"} {
		hookReq(t, !re.MatchString(skip), "preToolUse matcher %q must exclude non-MCP tool %q", pre[0].Matcher, skip)
	}
	for _, match := range []string{"MCP:nex_workspace", "mcp__nectere__nex_board_post", "nex_wait"} {
		hookReq(t, re.MatchString(match), "preToolUse matcher %q must match %q", pre[0].Matcher, match)
	}
}

func TestCursorBeforeSubmitPrompt_InjectsDeltaAndAdvisories(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	wsDir := filepath.Join(t.TempDir(), "ws")
	_ = os.MkdirAll(wsDir, 0o700)
	convID := "cur-bsp-1"
	sidecarToken := "cur-bsp-tok"

	var preInvMu sync.Mutex
	var preInvDeny bool
	port, _, _ := startCustomHookListener(t, func(path, token string, req map[string]any) (int, map[string]any) {
		if path != "/api/hooks/pre-invocation" {
			return 404, map[string]any{"error": "unexpected"}
		}
		preInvMu.Lock()
		deny := preInvDeny
		preInvMu.Unlock()
		if deny {
			return 200, map[string]any{"decision": "deny", "reason": "lease held elsewhere"}
		}
		return 200, map[string]any{
			"hookSpecificOutput": map[string]any{"additionalContext": "<nectere_board_delta head_seq=3/>"},
		}
	})
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: sidecarToken})
	if err := activeconv.WriteConvMeta(baseDir, convID, activeconv.Meta{
		SwarmID:     "swm-bsp",
		MemberName:  "@w1",
		BoardSeq:    3,
		LastSeenSeq: 1,
	}); err != nil {
		t.Fatalf("WriteConvMeta: %v", err)
	}
	appendCursorAdvisory(convID, "[Nectere] peer modified pkg/a.go")

	out, code := handleHookWithFormatAndExit(hookFormatCursor, "beforeSubmitPrompt", []byte(`{"conversation_id":"`+convID+`","workspace_roots":["`+wsDir+`"],"prompt":"continue"}`))
	hookReq(t, code == 0 && out["continue"] == true, "expected continue:true, got code=%d out=%v", code, out)
	ac, _ := out["additional_context"].(string)
	hookReq(t, strings.Contains(ac, "peer modified pkg/a.go") && strings.Contains(ac, "<nectere_board_delta head_seq=3/>"), "expected advisory + delta in beforeSubmitPrompt additional_context, got %q", ac)

	preInvMu.Lock()
	preInvDeny = true
	preInvMu.Unlock()
	denyOut, denyCode := handleHookWithFormatAndExit(hookFormatCursor, "beforeSubmitPrompt", []byte(`{"conversation_id":"`+convID+`","workspace_roots":["`+wsDir+`"],"prompt":"continue"}`))
	hookReq(t, denyCode == 2 && denyOut["continue"] == false && denyOut["user_message"] == "lease held elsewhere", "expected deny output, got code=%d out=%v", denyCode, denyOut)
}
