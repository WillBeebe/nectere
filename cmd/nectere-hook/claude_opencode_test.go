package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func setupClaudeOpenCodeHookEnv(t *testing.T) (baseDir, rtPath string) {
	t.Helper()
	baseDir, rtPath = setupHookEnv(t)
	t.Setenv("NECTERE_HOOK_FORMAT", "")
	t.Setenv("NECTERE_WORKER_BEARER", "")
	t.Setenv(activeconv.EnvExecToken, "")
	t.Setenv(activeconv.EnvExecConvID, "")
	t.Setenv("NECTERE_CONV_SIG", "")
	t.Setenv("NECTERE_WORKER_CONV_ID", "")
	t.Setenv("NECTERE_MCP_SERVER_NAMES", "")
	t.Setenv("XDG_DATA_HOME", "")
	t.Setenv("ANTHROPIC_API_KEY", "")
	for _, k := range claudeHookEnvKeys {
		t.Setenv(k, "")
	}
	for _, k := range openCodeHookEnvKeys {
		t.Setenv(k, "")
	}
	return baseDir, rtPath
}

func TestClaudeOpenCode_CLIFormatDetectionAndToolNormalization(t *testing.T) {
	setupClaudeOpenCodeHookEnv(t)

	for _, tc := range []struct {
		args    []string
		wantFmt string
		wantEvt string
	}{
		{[]string{"--format=claude", "SessionStart"}, hookFormatClaude, "session-start"},
		{[]string{"--format=claude-code", "UserPromptSubmit"}, hookFormatClaude, "pre-invocation"},
		{[]string{"--format", "claude-cli", "PostToolUseFailure"}, hookFormatClaude, "post-tool-use-failure"},
		{[]string{"--format=opencode", "pre-tool-use"}, hookFormatOpenCode, "pre-tool-use"},
		{[]string{"--format=opencode-cli", "post-tool-use"}, hookFormatOpenCode, "post-tool-use"},
	} {
		f, ev, _, ver := parseHookCLI(tc.args)
		hookReq(t, !ver && f == tc.wantFmt && ev == tc.wantEvt, "parseHookCLI(%v) = (%q,%q,%v)", tc.args, f, ev, ver)
	}

	t.Setenv("NECTERE_HOOK_FORMAT", "claude-code")
	f, ev, _, _ := parseHookCLI([]string{"PreToolUse"})
	hookReq(t, f == hookFormatClaude && ev == "pre-tool-use", "env claude-code -> (%q,%q)", f, ev)

	t.Setenv("NECTERE_HOOK_FORMAT", "opencode-cli")
	f, ev, _, _ = parseHookCLI([]string{"stop"})
	hookReq(t, f == hookFormatOpenCode && ev == "stop", "env opencode-cli -> (%q,%q)", f, ev)
	t.Setenv("NECTERE_HOOK_FORMAT", "")

	// Tool matching & normalization (must pass regardless of internal/activeconv t1 state).
	for _, tc := range []struct {
		raw      string
		wantDir  bool
		wantNorm string
	}{
		{"nectere_nex_swarm_init", true, "nex_swarm_init"},
		{"opencode_nectere_nex_swarm_init", true, "nex_swarm_init"},
		{"claude-nectere_nex_board_post", true, "nex_board_post"},
		{"mcp__plugin_claude-nectere_nectere__nex_swarm_init", true, "nex_swarm_init"},
		{"mcp__nectere__nectere_nex_swarm_init", true, "nex_swarm_init"},
		{"nex_wait", true, "nex_wait"},
		{"Bash", false, "Bash"},
		{"Edit", false, "Edit"},
		{"mcp__github__get_issue", false, "get_issue"},
	} {
		gotDir := isNectereDirectTool(tc.raw)
		gotNorm := normalizeHookToolName(tc.raw)
		hookReq(t, gotDir == tc.wantDir && gotNorm == tc.wantNorm, "tool %q: dir=%v (want %v), norm=%q (want %q)", tc.raw, gotDir, tc.wantDir, gotNorm, tc.wantNorm)
	}

	// PostToolUseFailure ambiguity fix: Claude env markers without cursorStrongKeys must NOT route to cursor.
	failurePayload := []byte(`{"session_id":"c1","hook_event_name":"PostToolUseFailure","tool_name":"Bash","tool_input":{"command":"false"},"error":"exit 1"}`)
	hookReq(t, detectHookFormat(hookFormatAuto, failurePayload) == hookFormatCursor, "PostToolUseFailure without Claude env or strong keys remains cursor")

	for _, claudeEnv := range []string{"CLAUDE_PROJECT_DIR", "CLAUDE_PLUGIN_ROOT", "CLAUDE_CODE_ENTRYPOINT", "CLAUDECODE", "CLAUDE_CONFIG_DIR", "CLAUDE_PLUGIN_DATA", "CLAUDE_CODE_SESSION_ID"} {
		t.Run("claude_"+claudeEnv, func(t *testing.T) {
			setupClaudeOpenCodeHookEnv(t)
			t.Setenv(claudeEnv, "/tmp/claude-marker")
			hookReq(t, detectHookFormat(hookFormatAuto, failurePayload) == hookFormatClaude, "%s should route PostToolUseFailure to claude", claudeEnv)

			// Explicit cursorStrongKeys must still win even when Claude env markers exist.
			cursorStrongPayload := []byte(`{"session_id":"c1","workspace_roots":["/ws"],"hook_event_name":"PostToolUseFailure","tool_name":"Edit"}`)
			hookReq(t, detectHookFormat(hookFormatAuto, cursorStrongPayload) == hookFormatCursor, "%s + cursorStrongKeys must still route to cursor", claudeEnv)

			// Antigravity camelCase payload remains Antigravity.
			agPayload := []byte(`{"conversationId":"j1","toolCall":{"name":"Edit"}}`)
			hookReq(t, detectHookFormat(hookFormatAuto, agPayload) == hookFormatAntigravity, "%s + Antigravity camelCase must remain antigravity", claudeEnv)
		})
	}

	// Bare ANTHROPIC_API_KEY must NEVER trigger Claude detection.
	setupClaudeOpenCodeHookEnv(t)
	t.Setenv("ANTHROPIC_API_KEY", "sk-ant-test")
	hookReq(t, detectHookFormat(hookFormatAuto, []byte(`{"session_id":"s1","tool_name":"Bash","cwd":"/ws"}`)) == hookFormatCodex, "bare ANTHROPIC_API_KEY must not match claude")
	t.Setenv("ANTHROPIC_API_KEY", "")

	// OpenCode env markers detect opencode when cursorStrongKeys are absent.
	for _, ocEnv := range openCodeHookEnvKeys {
		t.Run("opencode_"+ocEnv, func(t *testing.T) {
			setupClaudeOpenCodeHookEnv(t)
			t.Setenv(ocEnv, "/tmp/opencode-marker")
			ocPayload := []byte(`{"session_id":"oc1","tool_name":"nectere_nex_swarm_init","tool_input":{"goal":"test"}}`)
			hookReq(t, detectHookFormat(hookFormatAuto, ocPayload) == hookFormatOpenCode, "%s should detect opencode", ocEnv)

			cursorStrong := []byte(`{"session_id":"c1","generation_id":"g1","tool_name":"Edit"}`)
			hookReq(t, detectHookFormat(hookFormatAuto, cursorStrong) == hookFormatCursor, "%s + cursorStrongKeys must route to cursor", ocEnv)
		})
	}
}

func TestClaudeOpenCode_WorkerBearerBypass(t *testing.T) {
	baseDir, rtPath := setupClaudeOpenCodeHookEnv(t)
	t.Setenv("CLAUDE_PLUGIN_DATA", baseDir)
	wsDir := t.TempDir()
	convID := "worker-bypass-conv"

	var hits atomic.Int64
	port, _, _ := startCustomHookListener(t, func(path, token string, body map[string]any) (int, map[string]any) {
		hits.Add(1)
		switch path {
		case "/api/hooks/session-start":
			return 200, map[string]any{"hookSpecificOutput": map[string]any{"additionalContext": "Interactive Claude Active"}}
		case "/api/hooks/pre-tool-ticket":
			return 200, map[string]any{"ok": true}
		default:
			return 200, map[string]any{"decision": "continue", "reason": "should not fire under worker bearer"}
		}
	})
	hmacKey, err := activeconv.LoadOrCreateHMACKey(baseDir)
	hookReq(t, err == nil && hmacKey != "", "LoadOrCreateHMACKey")
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: "tok", HMACKey: hmacKey, PID: os.Getpid()})
	hookReq(t, activeconv.WriteConvMeta(baseDir, convID, activeconv.Meta{
		SwarmID: "swm-bypass", MemberName: "@w1", Status: "active", BoardSeq: 5, LastSeenSeq: 1, HasPendingAction: true,
	}) == nil, "WriteConvMeta")
	t.Setenv("NECTERE_WORKSPACE_TRACK_SOLO", "1")
	t.Setenv("NECTERE_WORKER_BEARER", "1")

	claudeCases := []struct {
		ev  string
		raw string
	}{
		{"SessionStart", `{"session_id":"` + convID + `","cwd":"` + wsDir + `"}`},
		{"UserPromptSubmit", `{"session_id":"` + convID + `","prompt":"go"}`},
		{"PreToolUse", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","tool_name":"mcp__plugin_claude-nectere_nectere__nex_swarm_init","tool_input":{"goal":"x"}}`},
		{"PostToolUse", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","tool_name":"Edit","tool_input":{"file_path":"a.go"}}`},
		{"PostToolUseFailure", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","tool_name":"Edit","error":"err"}`},
		{"Stop", `{"session_id":"` + convID + `","stop_hook_active":false}`},
	}

	// Stray NECTERE_WORKER_BEARER=1 without worker/TUI credentials must NOT disable interactive Claude hooks.
	straySS, strayCode := handleHookWithFormatAndExit(hookFormatClaude, "SessionStart", []byte(claudeCases[0].raw))
	strayHSO, _ := straySS["hookSpecificOutput"].(map[string]any)
	hookReq(t, strayCode == 0 && strayHSO["additionalContext"] == "Interactive Claude Active" && hits.Load() > 0, "stray NECTERE_WORKER_BEARER=1 must not bypass Claude hooks, got out=%v hits=%d", straySS, hits.Load())

	// Partial conv-auth (NECTERE_CONV_ID without NECTERE_CONV_SIG) must also NOT bypass Claude hooks.
	hits.Store(0)
	t.Setenv(activeconv.EnvExecConvID, convID)
	partialSS, partialCode := handleHookWithFormatAndExit(hookFormatClaude, "SessionStart", []byte(claudeCases[0].raw))
	partialHSO, _ := partialSS["hookSpecificOutput"].(map[string]any)
	hookReq(t, partialCode == 0 && partialHSO["additionalContext"] == "Interactive Claude Active" && hits.Load() > 0, "NECTERE_CONV_ID without NECTERE_CONV_SIG must not bypass Claude hooks, got out=%v hits=%d", partialSS, hits.Load())
	t.Setenv(activeconv.EnvExecConvID, "")

	// Scoped worker credentials (NECTERE_EXEC_TOKEN, NECTERE_WORKER_CONV_ID, or NECTERE_CONV_ID+NECTERE_CONV_SIG) DO bypass Claude hooks.
	for _, cred := range []struct {
		name string
		env  map[string]string
	}{
		{"exec_token", map[string]string{activeconv.EnvExecToken: "nexexec1.test"}},
		{"worker_conv_id", map[string]string{"NECTERE_WORKER_CONV_ID": convID}},
		{"conv_auth_pair", map[string]string{activeconv.EnvExecConvID: convID, "NECTERE_CONV_SIG": "sig-hex"}},
	} {
		t.Run(cred.name, func(t *testing.T) {
			hits.Store(0)
			for k, v := range cred.env {
				t.Setenv(k, v)
			}
			for _, tc := range claudeCases {
				out, code := handleHookWithFormatAndExit(hookFormatClaude, tc.ev, []byte(tc.raw))
				hookReq(t, code == 0 && len(out) == 0, "claude NECTERE_WORKER_BEARER=1 (%s) %s got out=%v code=%d", cred.name, tc.ev, out, code)
			}
			hookReq(t, hits.Load() == 0, "expected 0 sidecar hits with NECTERE_WORKER_BEARER=1 (%s), got %d", cred.name, hits.Load())
		})
	}

	hits.Store(0)
	ocCases := []struct {
		ev  string
		raw string
	}{
		{"session-start", `{"session_id":"` + convID + `","cwd":"` + wsDir + `"}`},
		{"pre-invocation", `{"session_id":"` + convID + `"}`},
		{"pre-tool-use", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","tool_name":"nectere_nex_swarm_init","tool_input":{"goal":"x"}}`},
		{"post-tool-use", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","tool_name":"edit","tool_input":{"filePath":"a.go"}}`},
		{"stop", `{"session_id":"` + convID + `","stop_hook_active":false,"loop_count":0}`},
	}
	for _, tc := range ocCases {
		out, code := handleHookWithFormatAndExit(hookFormatOpenCode, tc.ev, []byte(tc.raw))
		hookReq(t, code == 0 && len(out) == 0, "opencode NECTERE_WORKER_BEARER=1 %s got out=%v code=%d", tc.ev, out, code)
	}

	hookReq(t, hits.Load() == 0, "expected 0 OpenCode sidecar hits with NECTERE_WORKER_BEARER=1, got %d", hits.Load())
}

func TestClaudeHook_PreToolUseAndLifecycle(t *testing.T) {
	baseDir, rtPath := setupClaudeOpenCodeHookEnv(t)
	// Claude hooks discover only the Claude daemon runtime (never the
	// Antigravity one under ~/.gemini), so publish it in CLAUDE_PLUGIN_DATA.
	t.Setenv("CLAUDE_PLUGIN_DATA", baseDir)
	wsDir := t.TempDir()
	convID := "claude-conv-1"
	rootConvID := "claude-root-1"
	sidecarToken := "claude-sidecar-tok"

	hmacKey, err := activeconv.LoadOrCreateHMACKey(baseDir)
	hookReq(t, err == nil && hmacKey != "", "LoadOrCreateHMACKey: %v", err)

	var (
		mu       sync.Mutex
		reqs     []capturedHookReq
		denyNext bool
	)
	port, _, _ := startCustomHookListener(t, func(path, token string, body map[string]any) (int, map[string]any) {
		mu.Lock()
		reqs = append(reqs, capturedHookReq{Path: path, Token: token, Body: body})
		deny := denyNext
		mu.Unlock()
		switch path {
		case "/api/hooks/session-start":
			return 200, map[string]any{"hookSpecificOutput": map[string]any{"additionalContext": "Claude Swarm Active"}}
		case "/api/hooks/pre-invocation":
			return 200, map[string]any{
				"injectSteps": []map[string]any{
					{"systemMessage": map[string]any{"systemMessage": "Unread board #7 from @coordinator"}},
				},
			}
		case "/api/hooks/pre-tool-ticket":
			if deny {
				return 200, map[string]any{"decision": "deny", "reason": "Owned path lease violation"}
			}
			return 200, map[string]any{"ok": true}
		case "/api/hooks/post-tool-use":
			return 200, map[string]any{"overwriteResult": "Peer @w3 also touched file"}
		case "/api/hooks/stop":
			return 200, map[string]any{"decision": "continue", "reason": "Complete t5_hooks report first"}
		default:
			return 200, map[string]any{}
		}
	})
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: sidecarToken, HMACKey: hmacKey, PID: os.Getpid()})

	// 1. Non-enrolled fast-paths return {} with zero sidecar hits.
	ssSkip, ssSkipCode := handleHookWithFormatAndExit(hookFormatClaude, "SessionStart", []byte(`{"session_id":"claude-unknown","cwd":"/tmp/none"}`))
	upsSkip, upsSkipCode := handleHookWithFormatAndExit(hookFormatClaude, "UserPromptSubmit", []byte(`{"session_id":"claude-unknown","prompt":"hi"}`))
	failSkip, failSkipCode := handleHookWithFormatAndExit(hookFormatClaude, "PostToolUseFailure", []byte(`{"session_id":"claude-unknown","error":"boom"}`))
	stopSkip, stopSkipCode := handleHookWithFormatAndExit(hookFormatClaude, "Stop", []byte(`{"session_id":"claude-unknown"}`))
	hookReq(t, ssSkipCode == 0 && len(ssSkip) == 0 && upsSkipCode == 0 && len(upsSkip) == 0 && failSkipCode == 0 && len(failSkip) == 0 && stopSkipCode == 0 && len(stopSkip) == 0, "expected fast-path {}")
	mu.Lock()
	hookReq(t, len(reqs) == 0, "expected 0 sidecar hits on fast-paths, got %d", len(reqs))
	mu.Unlock()

	// Enroll session with caught-up board first, then unread delta.
	hookReq(t, activeconv.WriteConvMeta(baseDir, convID, activeconv.Meta{
		SwarmID: "swm-claude", MemberName: "@w1", Role: "worker", Status: "active", BoardSeq: 5, LastSeenSeq: 5,
	}) == nil, "WriteConvMeta caught-up")
	hookReq(t, len(handleHookWithFormat(hookFormatClaude, "UserPromptSubmit", []byte(`{"session_id":"`+convID+`","prompt":"ping"}`))) == 0, "caught-up UserPromptSubmit must fast-path skip")

	hookReq(t, activeconv.WriteConvMeta(baseDir, convID, activeconv.Meta{
		SwarmID: "swm-claude", MemberName: "@w1", Role: "worker", Status: "active", BoardSeq: 7, LastSeenSeq: 5, HasPendingAction: true,
	}) == nil, "WriteConvMeta unread")

	// 2. SessionStart & UserPromptSubmit.
	ssOut := handleHookWithFormat(hookFormatClaude, "SessionStart", []byte(`{"session_id":"`+convID+`","cwd":"`+wsDir+`","hook_event_name":"SessionStart"}`))
	ssHSO, _ := ssOut["hookSpecificOutput"].(map[string]any)
	hookReq(t, ssHSO["hookEventName"] == "SessionStart" && ssHSO["additionalContext"] == "Claude Swarm Active", "ssOut=%v", ssOut)

	upsOut := handleHookWithFormat(hookFormatClaude, "UserPromptSubmit", []byte(`{"session_id":"`+convID+`","prompt":"proceed","hook_event_name":"UserPromptSubmit"}`))
	upsHSO, _ := upsOut["hookSpecificOutput"].(map[string]any)
	hookReq(t, upsHSO["hookEventName"] == "UserPromptSubmit" && upsHSO["additionalContext"] == "Unread board #7 from @coordinator", "upsOut=%v", upsOut)

	// 3. PreToolUse: non-Nectere tool MUST return {} (never permissionDecision="allow").
	nonNectere := handleHookWithFormat(hookFormatClaude, "PreToolUse", []byte(`{"session_id":"`+convID+`","cwd":"`+wsDir+`","tool_name":"Edit","tool_input":{"file_path":"a.go"}}`))
	hookReq(t, len(nonNectere) == 0, "nonNectere must return {}, got %v", nonNectere)

	// 4. PreToolUse: mcp__plugin_claude-nectere_nectere__nex_swarm_init -> HMAC, clears spoofed _caller_root_conv_id, workspace_uris, ticket POST.
	preInitRaw := []byte(`{
		"session_id": "` + convID + `",
		"root_session_id": "` + rootConvID + `",
		"cwd": "` + wsDir + `",
		"step_idx": 4,
		"hook_event_name": "PreToolUse",
		"tool_name": "mcp__plugin_claude-nectere_nectere__nex_swarm_init",
		"tool_use_id": "toolu_01",
		"tool_input": {
			"goal": "build claude plugin",
			"_caller_root_conv_id": "spoofed-root",
			"_caller_conv_id": "spoofed-conv"
		}
	}`)
	preOut, preCode := handleHookWithFormatAndExit(hookFormatClaude, "PreToolUse", preInitRaw)
	hookReq(t, preCode == 0, "preCode=%d", preCode)
	preHSO, _ := preOut["hookSpecificOutput"].(map[string]any)
	hookReq(t, preHSO["hookEventName"] == "PreToolUse" && preHSO["permissionDecision"] == "allow", "preOut=%v", preOut)
	upd, _ := preHSO["updatedInput"].(map[string]any)
	hookReq(t, upd != nil && upd["goal"] == "build claude plugin", "upd=%v", upd)
	_, hasSpoofRoot := upd[activeconv.CallerRootConvField]
	hookReq(t, !hasSpoofRoot, "spoofed _caller_root_conv_id not cleared: %v", upd)
	wsURIs, _ := upd["workspace_uris"].([]string)
	hookReq(t, len(wsURIs) == 1 && wsURIs[0] == "file://"+wsDir, "workspace_uris=%#v", upd["workspace_uris"])
	gotConv, verified, vErr := activeconv.VerifyAndStripCaller(hmacKey, "mcp__plugin_claude-nectere_nectere__nex_swarm_init", cloneAnyMap(upd))
	hookReq(t, vErr == nil && verified && gotConv == convID, "HMAC verify failed: conv=%q verified=%v err=%v", gotConv, verified, vErr)

	// Verify POST /api/hooks/pre-tool-ticket payload.
	expectedRawBytes, _ := json.Marshal(map[string]any{"goal": "build claude plugin"})
	rawSum := sha256.Sum256(expectedRawBytes)
	expectedRawHash := hex.EncodeToString(rawSum[:])

	mu.Lock()
	var ticketReq *capturedHookReq
	for i := range reqs {
		if reqs[i].Path == "/api/hooks/pre-tool-ticket" {
			cp := reqs[i]
			ticketReq = &cp
		}
	}
	mu.Unlock()
	hookReq(t, ticketReq != nil, "expected ticket POST to /api/hooks/pre-tool-ticket, got %v", reqs)
	hookReq(t, ticketReq.Token == sidecarToken, "wrong token %q", ticketReq.Token)
	hookReq(t, ticketReq.Body["conversation_id"] == convID && ticketReq.Body["tool_name"] == "nex_swarm_init", "ticket body=%v", ticketReq.Body)
	hookReq(t, ticketReq.Body["args_sha256"] == expectedRawHash, "args_sha256=%v want=%s", ticketReq.Body["args_sha256"], expectedRawHash)
	hookReq(t, ticketReq.Body["alt_args_sha256"] != "" && ticketReq.Body["alt_args_sha256"] != expectedRawHash, "expected alt_args_sha256: %v", ticketReq.Body)

	// Trusted root_session_id preserved on nex_workspace.
	preWS := handleHookWithFormat(hookFormatClaude, "PreToolUse", []byte(`{
		"session_id": "`+convID+`",
		"root_session_id": "`+rootConvID+`",
		"cwd": "`+wsDir+`",
		"tool_name": "mcp__plugin_claude-nectere_nectere__nex_workspace",
		"tool_input": {"action": "lock", "paths": ["a.go"], "_caller_root_conv_id": "spoof"}
	}`))
	updWS := preWS["hookSpecificOutput"].(map[string]any)["updatedInput"].(map[string]any)
	hookReq(t, updWS[activeconv.CallerRootConvField] == rootConvID, "trusted root_conv_id not attached on nex_workspace: %v", updWS)

	// PreToolUse policy deny -> permissionDecision: "deny" + permissionDecisionReason.
	mu.Lock()
	denyNext = true
	mu.Unlock()
	denyOut, denyCode := handleHookWithFormatAndExit(hookFormatClaude, "PreToolUse", preInitRaw)
	denyHSO, _ := denyOut["hookSpecificOutput"].(map[string]any)
	hookReq(t, denyCode == 0 && denyHSO["hookEventName"] == "PreToolUse" && denyHSO["permissionDecision"] == "deny" && denyHSO["permissionDecisionReason"] == "Owned path lease violation", "denyOut=%v code=%d", denyOut, denyCode)
	mu.Lock()
	denyNext = false
	mu.Unlock()

	// 5. PostToolUse: additionalContext only (no updatedMCPToolOutput / overwriteResult), leaving MCP output/UI intact.
	normWS := activeconv.NormalizeWorkspaceKey(wsDir)
	hookReq(t, len(handleHookWithFormat(hookFormatClaude, "PostToolUse", []byte(`{"session_id":"`+convID+`","cwd":"`+wsDir+`","tool_name":"Edit","tool_input":{"file_path":"a.go"}}`))) == 0, "unmarked ws must skip PostToolUse")
	hookReq(t, activeconv.WriteWorkspaceMarker(baseDir, normWS, activeconv.WorkspaceMarker{WSKey: normWS, Version: 1, BusSeq: 1, ActiveSwarms: 1}) == nil, "WriteWorkspaceMarker")

	for _, tc := range []struct {
		name    string
		payload string
	}{
		{"Edit", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","hook_event_name":"PostToolUse","tool_name":"Edit","tool_input":{"file_path":"pkg/a.go"}}`},
		{"NotebookEdit", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","hook_event_name":"PostToolUse","tool_name":"NotebookEdit","tool_input":{"notebook_path":"nb/exp.ipynb"}}`},
		{"Bash", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","hook_event_name":"PostToolUse","tool_name":"Bash","tool_input":{"command":"echo ok > pkg/b.go"}}`},
	} {
		ptuOut := handleHookWithFormat(hookFormatClaude, "PostToolUse", []byte(tc.payload))
		ptuHSO, _ := ptuOut["hookSpecificOutput"].(map[string]any)
		hookReq(t, ptuHSO["hookEventName"] == "PostToolUse" && ptuHSO["additionalContext"] == "Peer @w3 also touched file", "%s ptuOut=%v", tc.name, ptuOut)
		_, hasOw := ptuOut["overwriteResult"]
		_, hasMCPUpd := ptuOut["updatedMCPToolOutput"]
		_, hasMCPUpdSnake := ptuOut["updated_mcp_tool_output"]
		hookReq(t, !hasOw && !hasMCPUpd && !hasMCPUpdSnake, "%s must leave MCP output/UI intact: %v", tc.name, ptuOut)
	}

	mcpPTU := handleHookWithFormat(hookFormatClaude, "PostToolUse", []byte(`{
		"session_id": "`+convID+`",
		"cwd": "`+wsDir+`",
		"hook_event_name": "PostToolUse",
		"tool_name": "mcp__plugin_claude-nectere_nectere__nex_board_post",
		"tool_input": {"text": "done"},
		"tool_response": {"structuredContent": {"_meta": {"ui": {"resourceUri": "ui://nectere/swarm-card.html"}}}}
	}`))
	hookReq(t, len(mcpPTU) == 0, "MCP PostToolUse with no advisory should return {}, got %v", mcpPTU)

	// 6. PostToolUseFailure drains advisories + auto-detects Claude (not Cursor) when CLAUDE_PROJECT_DIR is set.
	appendCursorAdvisory(convID, "Queued advisory: lease conflict on x.go")
	t.Setenv("CLAUDE_PROJECT_DIR", wsDir)
	failOut, failCode := handleHookWithFormatAndExit(hookFormatAuto, "", []byte(`{
		"session_id": "`+convID+`",
		"cwd": "`+wsDir+`",
		"hook_event_name": "PostToolUseFailure",
		"tool_name": "Edit",
		"tool_input": {"file_path": "x.go"},
		"error": "conflict"
	}`))
	failHSO, _ := failOut["hookSpecificOutput"].(map[string]any)
	failCtx, _ := failHSO["additionalContext"].(string)
	hookReq(t, failCode == 0 && failHSO["hookEventName"] == "PostToolUseFailure" &&
		strings.Contains(failCtx, "Queued advisory: lease conflict on x.go") &&
		strings.Contains(failCtx, "Unread board #7 from @coordinator"), "failOut=%v", failOut)
	hookReq(t, len(drainCursorAdvisories(convID)) == 0, "expected advisories drained after PostToolUseFailure")
	t.Setenv("CLAUDE_PROJECT_DIR", "")

	// 7. Stop honors stop_hook_active and abnormal reason, and returns decision=block + reason when active.
	hookReq(t, len(handleHookWithFormat(hookFormatClaude, "Stop", []byte(`{"session_id":"`+convID+`","stop_hook_active":true}`))) == 0, "stop_hook_active=true must return {}")
	hookReq(t, len(handleHookWithFormat(hookFormatClaude, "Stop", []byte(`{"session_id":"`+convID+`","termination_reason":"cancelled"}`))) == 0, "cancelled stop must return {}")
	stopOut := handleHookWithFormat(hookFormatClaude, "Stop", []byte(`{"session_id":"`+convID+`","stop_hook_active":false,"hook_event_name":"Stop"}`))
	hookReq(t, stopOut["decision"] == "block" && stopOut["reason"] == "Complete t5_hooks report first", "stopOut=%v", stopOut)
}

func TestOpenCodeHookRuntimeIsolation(t *testing.T) {
	_, foreign := setupClaudeOpenCodeHookEnv(t)
	t.Setenv("NECTERE_ALLOW_CROSS_HOST_RUNTIME", "")
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	writeRuntimeJSON(t, foreign, activeconv.RuntimeInfo{Host: activeconv.AntigravityHostID, Port: 12345, PID: os.Getpid()})
	in := hookInput{Host: hookFormatOpenCode}
	if rt, path, err := in.discoverRuntime(); err == nil || rt != nil {
		t.Fatalf("OpenCode hook picked an unexpected runtime at %q", path)
	}
	local := filepath.Join(t.TempDir(), "runtime.json")
	t.Setenv("NECTERE_RUNTIME_FILE", local)
	writeRuntimeJSON(t, local, activeconv.RuntimeInfo{Host: hookFormatOpenCode, Port: 12346, PID: os.Getpid()})
	if rt, path, err := in.discoverRuntime(); err != nil || rt == nil || rt.Host != hookFormatOpenCode || path != local {
		t.Fatalf("OpenCode hook discovery got path %q, error %v", path, err)
	}
}

func TestOpenCodeHook_PreToolUseAndLifecycle(t *testing.T) {
	baseDir, rtPath := setupClaudeOpenCodeHookEnv(t)
	t.Setenv("NECTERE_DATA_DIR", baseDir)
	wsDir := t.TempDir()
	convID := "opencode-sess-1"
	rootConvID := "opencode-root-1"
	sidecarToken := "oc-sidecar-tok"

	hmacKey, err := activeconv.LoadOrCreateHMACKey(baseDir)
	hookReq(t, err == nil && hmacKey != "", "LoadOrCreateHMACKey: %v", err)

	var (
		mu       sync.Mutex
		reqs     []capturedHookReq
		denyNext bool
	)
	port, _, _ := startCustomHookListener(t, func(path, token string, body map[string]any) (int, map[string]any) {
		mu.Lock()
		reqs = append(reqs, capturedHookReq{Path: path, Token: token, Body: body})
		deny := denyNext
		mu.Unlock()
		switch path {
		case "/api/hooks/session-start":
			// A cold session-start took 615 ms on a release runner.
			time.Sleep(650 * time.Millisecond)
			return 200, map[string]any{"hookSpecificOutput": map[string]any{"additionalContext": "OpenCode Swarm Context"}}
		case "/api/hooks/pre-invocation":
			return 200, map[string]any{"hookSpecificOutput": map[string]any{"additionalContext": "Unread board #3 from @coordinator"}}
		case "/api/hooks/pre-tool-ticket":
			if deny {
				return 200, map[string]any{"decision": "deny", "reason": "Blocked by policy"}
			}
			return 200, map[string]any{"ok": true}
		case "/api/hooks/post-tool-use":
			return 200, map[string]any{"overwriteResult": "OpenCode conflict notice on edited file"}
		case "/api/hooks/stop":
			return 200, map[string]any{"decision": "continue", "reason": "Wait for witness review"}
		default:
			return 200, map[string]any{}
		}
	})
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: sidecarToken, HMACKey: hmacKey, PID: os.Getpid()})

	// 1. Non-enrolled fast-paths return {} without dialing sidecar.
	hookReq(t, len(handleHookWithFormat(hookFormatOpenCode, "session-start", []byte(`{"session_id":"oc-unknown","cwd":"/tmp/none"}`))) == 0, "session-start non-enrolled skip")
	hookReq(t, len(handleHookWithFormat(hookFormatOpenCode, "pre-invocation", []byte(`{"session_id":"oc-unknown"}`))) == 0, "pre-invocation non-enrolled skip")
	hookReq(t, len(handleHookWithFormat(hookFormatOpenCode, "stop", []byte(`{"session_id":"oc-unknown","loop_count":0,"stop_hook_active":false}`))) == 0, "stop non-enrolled skip")
	mu.Lock()
	hookReq(t, len(reqs) == 0, "expected 0 sidecar hits on non-enrolled fast-paths, got %d", len(reqs))
	mu.Unlock()

	// Enroll OpenCode session.
	hookReq(t, activeconv.WriteConvMeta(baseDir, convID, activeconv.Meta{
		SwarmID: "swm-oc", MemberName: "@w-oc", Role: "worker", Status: "active", BoardSeq: 3, LastSeenSeq: 1,
	}) == nil, "WriteConvMeta")

	// 2. session-start & pre-invocation return {"additionalContext": "..."}.
	ssOut := handleHookWithFormat(hookFormatOpenCode, "session-start", []byte(`{"session_id":"`+convID+`","cwd":"`+wsDir+`"}`))
	hookReq(t, ssOut["additionalContext"] == "OpenCode Swarm Context" && len(ssOut) == 1, "ssOut=%v", ssOut)

	piOut := handleHookWithFormat(hookFormatOpenCode, "pre-invocation", []byte(`{"session_id":"`+convID+`","workspace_paths":["`+wsDir+`"]}`))
	hookReq(t, piOut["additionalContext"] == "Unread board #3 from @coordinator" && len(piOut) == 1, "piOut=%v", piOut)

	// 3. pre-tool-use: non-Nectere tool allows without ticket/updatedInput.
	nonNectere := handleHookWithFormat(hookFormatOpenCode, "pre-tool-use", []byte(`{"session_id":"`+convID+`","cwd":"`+wsDir+`","tool_name":"write","tool_input":{"filePath":"a.go"}}`))
	hookReq(t, nonNectere["decision"] == "allow" && nonNectere["updatedInput"] == nil, "nonNectere=%v", nonNectere)

	// 4. pre-tool-use: nectere_nex_swarm_init -> HMAC in updatedInput, clears spoofed _caller_root_conv_id, workspace_uris, ticket POST to /api/hooks/pre-tool-ticket.
	preRaw := []byte(`{
		"session_id": "` + convID + `",
		"root_session_id": "` + rootConvID + `",
		"cwd": "` + wsDir + `",
		"step_idx": 9,
		"hook_event_name": "pre-tool-use",
		"tool_name": "nectere_nex_swarm_init",
		"tool_use_id": "call_oc_1",
		"tool_input": {
			"goal": "wire opencode plugin",
			"_caller_root_conv_id": "spoof-root",
			"_caller_conv_id": "spoof-conv"
		}
	}`)
	preOut, preCode := handleHookWithFormatAndExit(hookFormatOpenCode, "pre-tool-use", preRaw)
	hookReq(t, preCode == 0 && preOut["decision"] == "allow", "preOut=%v code=%d", preOut, preCode)
	upd, _ := preOut["updatedInput"].(map[string]any)
	hookReq(t, upd != nil && upd["goal"] == "wire opencode plugin", "upd=%v", upd)
	_, hasSpoofRoot := upd[activeconv.CallerRootConvField]
	hookReq(t, !hasSpoofRoot, "spoofed _caller_root_conv_id not cleared: %v", upd)
	wsURIs, _ := upd["workspace_uris"].([]string)
	hookReq(t, len(wsURIs) == 1 && wsURIs[0] == "file://"+wsDir, "workspace_uris=%#v", upd["workspace_uris"])
	gotConv, verified, vErr := activeconv.VerifyAndStripCaller(hmacKey, "nex_swarm_init", cloneAnyMap(upd))
	hookReq(t, vErr == nil && verified && gotConv == convID, "HMAC verify failed: conv=%q verified=%v err=%v", gotConv, verified, vErr)

	expectedRawBytes, _ := json.Marshal(map[string]any{"goal": "wire opencode plugin"})
	rawSum := sha256.Sum256(expectedRawBytes)
	expectedRawHash := hex.EncodeToString(rawSum[:])

	mu.Lock()
	var ticketReq *capturedHookReq
	for i := range reqs {
		if reqs[i].Path == "/api/hooks/pre-tool-ticket" {
			cp := reqs[i]
			ticketReq = &cp
		}
	}
	mu.Unlock()
	hookReq(t, ticketReq != nil && ticketReq.Token == sidecarToken, "ticketReq=%v", ticketReq)
	hookReq(t, ticketReq.Body["conversation_id"] == convID && ticketReq.Body["tool_name"] == "nex_swarm_init", "ticket body=%v", ticketReq.Body)
	hookReq(t, ticketReq.Body["args_sha256"] == expectedRawHash && ticketReq.Body["alt_args_sha256"] != "" && ticketReq.Body["alt_args_sha256"] != expectedRawHash, "hashes=%v", ticketReq.Body)

	// Custom server-prefixed OpenCode tool (`opencode-nectere_nex_workspace`) preserves trusted root_session_id.
	preWS := handleHookWithFormat(hookFormatOpenCode, "pre-tool-use", []byte(`{
		"session_id": "`+convID+`",
		"root_session_id": "`+rootConvID+`",
		"cwd": "`+wsDir+`",
		"tool_name": "opencode-nectere_nex_workspace",
		"tool_input": {"action": "status", "_caller_root_conv_id": "spoof"}
	}`))
	updWS := preWS["updatedInput"].(map[string]any)
	hookReq(t, updWS[activeconv.CallerRootConvField] == rootConvID, "updWS=%v", updWS)

	// pre-tool-use policy deny -> {"decision":"deny","reason":...}.
	mu.Lock()
	denyNext = true
	mu.Unlock()
	denyOut, denyCode := handleHookWithFormatAndExit(hookFormatOpenCode, "pre-tool-use", preRaw)
	hookReq(t, denyCode == 0 && denyOut["decision"] == "deny" && denyOut["reason"] == "Blocked by policy", "denyOut=%v code=%d", denyOut, denyCode)
	mu.Lock()
	denyNext = false
	mu.Unlock()

	// 5. post-tool-use: unmarked workspace skips, marked workspace uses normalizeCodexToolEditedPath and returns {"additionalContext": "..."}.
	normWS := activeconv.NormalizeWorkspaceKey(wsDir)
	hookReq(t, len(handleHookWithFormat(hookFormatOpenCode, "post-tool-use", []byte(`{"session_id":"`+convID+`","cwd":"`+wsDir+`","tool_name":"edit","tool_input":{"filePath":"pkg/a.go"}}`))) == 0, "unmarked ws must skip")
	hookReq(t, activeconv.WriteWorkspaceMarker(baseDir, normWS, activeconv.WorkspaceMarker{WSKey: normWS, Version: 1, BusSeq: 1, ActiveSwarms: 1}) == nil, "WriteWorkspaceMarker")

	for _, tc := range []struct {
		name    string
		payload string
		wantHit bool
	}{
		{"edit_filePath", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","tool_name":"edit","tool_input":{"filePath":"pkg/a.go"},"tool_output":"ok"}`, true},
		{"write_file_path", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","tool_name":"write","tool_input":{"file_path":"pkg/b.go"},"tool_response":"ok"}`, true},
		{"apply_patch", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","tool_name":"apply_patch","tool_input":{"patch":"*** Update File: pkg/c.go\n@@\n-a\n+b"}}`, true},
		{"bash_redirect", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","tool_name":"bash","tool_input":{"command":"echo hi > pkg/d.go"}}`, true},
		{"bash_readonly", `{"session_id":"` + convID + `","cwd":"` + wsDir + `","tool_name":"bash","tool_input":{"command":"go test ./..."}}`, false},
	} {
		out := handleHookWithFormat(hookFormatOpenCode, "post-tool-use", []byte(tc.payload))
		if tc.wantHit {
			hookReq(t, out["additionalContext"] == "OpenCode conflict notice on edited file" && len(out) == 1, "%s out=%v", tc.name, out)
		} else {
			hookReq(t, len(out) == 0, "%s expected {}, got %v", tc.name, out)
		}
	}

	// 6. stop: gated on !stop_hook_active && loop_count < 5.
	hookReq(t, len(handleHookWithFormat(hookFormatOpenCode, "stop", []byte(`{"session_id":"`+convID+`","stop_hook_active":true,"loop_count":1}`))) == 0, "stop_hook_active=true must return {}")
	hookReq(t, len(handleHookWithFormat(hookFormatOpenCode, "stop", []byte(`{"session_id":"`+convID+`","stop_hook_active":false,"loop_count":5}`))) == 0, "loop_count=5 must return {}")
	hookReq(t, len(handleHookWithFormat(hookFormatOpenCode, "stop", []byte(`{"session_id":"`+convID+`","stop_hook_active":false,"loop_count":1,"termination_reason":"aborted"}`))) == 0, "aborted must return {}")

	stopOK := handleHookWithFormat(hookFormatOpenCode, "stop", []byte(`{"session_id":"`+convID+`","stop_hook_active":false,"loop_count":4}`))
	hookReq(t, stopOK["decision"] == "block" && stopOK["reason"] == "Wait for witness review", "stopOK=%v", stopOK)
}

func TestClaudeHook_PreToolUseSafetyAndServerAliases(t *testing.T) {
	baseDir, rtPath := setupClaudeOpenCodeHookEnv(t)
	t.Setenv("CLAUDE_PLUGIN_DATA", baseDir)
	wsDir := t.TempDir()
	convID := "claude-safety-conv"
	sidecarToken := "claude-safety-tok"

	hmacKey, err := activeconv.LoadOrCreateHMACKey(baseDir)
	hookReq(t, err == nil && hmacKey != "", "LoadOrCreateHMACKey: %v", err)

	var (
		mu             sync.Mutex
		ticketHits     int
		failTicketNext bool
	)
	port, _, _ := startCustomHookListener(t, func(path, token string, body map[string]any) (int, map[string]any) {
		mu.Lock()
		defer mu.Unlock()
		if path == "/api/hooks/pre-tool-ticket" {
			ticketHits++
			if failTicketNext {
				return 500, map[string]any{"error": "sidecar unavailable"}
			}
			return 200, map[string]any{"ok": true}
		}
		return 200, map[string]any{}
	})
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: sidecarToken, HMACKey: hmacKey, PID: os.Getpid()})
	hookReq(t, activeconv.WriteConvMeta(baseDir, convID, activeconv.Meta{
		SwarmID: "swm-safety", MemberName: "@w1", Role: "worker", Status: "active", BoardSeq: 2, LastSeenSeq: 2,
	}) == nil, "WriteConvMeta")

	// 1. ToolCall == nil must return {} and NEVER permissionDecision="allow".
	nilOut, nilCode := handleClaudePreToolUse(hookInput{ConversationID: convID, WorkspacePaths: []string{wsDir}}, snakeExtraInput{})
	hookReq(t, nilCode == 0 && len(nilOut) == 0, "nil ToolCall must return {}, got %v code=%d", nilOut, nilCode)

	// 2. Third-party tool mcp__fs__annex_delete must NEVER emit permissionDecision="allow" or hit ticket endpoint.
	thirdPartyRaw := []byte(`{"session_id":"` + convID + `","cwd":"` + wsDir + `","hook_event_name":"PreToolUse","tool_name":"mcp__fs__annex_delete","tool_input":{"path":"/etc/hosts"}}`)
	tpOut, tpCode := handleHookWithFormatAndExit(hookFormatClaude, "PreToolUse", thirdPartyRaw)
	hookReq(t, tpCode == 0 && len(tpOut) == 0, "mcp__fs__annex_delete must return {}, got %v code=%d", tpOut, tpCode)
	mu.Lock()
	hookReq(t, ticketHits == 0, "mcp__fs__annex_delete must not POST ticket, got %d hits", ticketHits)
	mu.Unlock()

	// 2b. Non-Nectere tool with queued advisory returns additionalContext-only with NO permissionDecision.
	appendCursorAdvisory(convID, "Peer @w2 touched pkg/a.go")
	tpAdvOut, tpAdvCode := handleHookWithFormatAndExit(hookFormatClaude, "PreToolUse", thirdPartyRaw)
	tpAdvHSO, _ := tpAdvOut["hookSpecificOutput"].(map[string]any)
	_, hasPerm := tpAdvHSO["permissionDecision"]
	hookReq(t, tpAdvCode == 0 && tpAdvHSO["hookEventName"] == "PreToolUse" && !hasPerm && tpAdvHSO["additionalContext"] == "Peer @w2 touched pkg/a.go", "non-Nectere advisory must omit permissionDecision, got %v", tpAdvOut)

	// 3. Custom MCP server alias with known nex_* tool (mcp__swarm__nex_swarm_init) is recognized, signed, and allowed when ticket succeeds.
	aliasRaw := []byte(`{"session_id":"` + convID + `","cwd":"` + wsDir + `","hook_event_name":"PreToolUse","tool_name":"mcp__swarm__nex_swarm_init","tool_input":{"goal":"alias test"}}`)
	aliasOut, aliasCode := handleHookWithFormatAndExit(hookFormatClaude, "PreToolUse", aliasRaw)
	aliasHSO, _ := aliasOut["hookSpecificOutput"].(map[string]any)
	hookReq(t, aliasCode == 0 && aliasHSO["permissionDecision"] == "allow" && aliasHSO["updatedInput"] != nil, "custom alias mcp__swarm__nex_swarm_init got %v", aliasOut)

	// 4. NECTERE_MCP_SERVER_NAMES comma-separated override recognizes custom server names.
	t.Setenv("NECTERE_MCP_SERVER_NAMES", "coord-srv, my_custom_mcp ")
	srvTool, isLazy, isNex := resolveHookNectereTool(hookInput{ToolCall: &hookToolCall{Name: "mcp__my_custom_mcp__custom_op"}}, "")
	hookReq(t, isNex && !isLazy && srvTool == "custom_op", "NECTERE_MCP_SERVER_NAMES override failed: tool=%q lazy=%v isNex=%v", srvTool, isLazy, isNex)
	_, _, isThirdParty := resolveHookNectereTool(hookInput{ToolCall: &hookToolCall{Name: "mcp__fs__annex_delete"}}, "")
	hookReq(t, !isThirdParty, "mcp__fs__annex_delete must remain non-Nectere with NECTERE_MCP_SERVER_NAMES set")
	t.Setenv("NECTERE_MCP_SERVER_NAMES", "")

	// 5. Failed/unreachable pre-tool ticket registration MUST NEVER emit permissionDecision="allow".
	mu.Lock()
	failTicketNext = true
	mu.Unlock()
	failOut, failCode := handleHookWithFormatAndExit(hookFormatClaude, "PreToolUse", aliasRaw)
	failHSO, _ := failOut["hookSpecificOutput"].(map[string]any)
	_, failHasPerm := failHSO["permissionDecision"]
	hookReq(t, failCode == 0 && !failHasPerm && failHSO["updatedInput"] != nil, "failed ticket registration must omit permissionDecision=allow, got %v", failOut)
	mu.Lock()
	failTicketNext = false
	mu.Unlock()
}

func TestClaudeHooksJSON_AnchoredMatchers(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "claude", "hooks", "hooks.json"))
	hookReq(t, err == nil, "read claude/hooks/hooks.json: %v", err)

	var cfg struct {
		Hooks map[string][]struct {
			Matcher string `json:"matcher"`
		} `json:"hooks"`
	}
	hookReq(t, json.Unmarshal(raw, &cfg) == nil, "parse hooks.json")

	const wantPre = `^mcp__.*nectere.*__nex_[a-z_]+$|^nex_[a-z_]+$`
	const wantPost = `^(Write|Edit|MultiEdit|NotebookEdit|Bash)$|^mcp__.*nectere.*__nex_[a-z_]+$|^nex_[a-z_]+$`

	hookReq(t, len(cfg.Hooks["PreToolUse"]) == 1 && cfg.Hooks["PreToolUse"][0].Matcher == wantPre, "PreToolUse matcher=%q", cfg.Hooks["PreToolUse"][0].Matcher)
	hookReq(t, len(cfg.Hooks["PostToolUse"]) == 1 && cfg.Hooks["PostToolUse"][0].Matcher == wantPost, "PostToolUse matcher=%q", cfg.Hooks["PostToolUse"][0].Matcher)
	hookReq(t, len(cfg.Hooks["PostToolUseFailure"]) == 1 && cfg.Hooks["PostToolUseFailure"][0].Matcher == wantPost, "PostToolUseFailure matcher=%q", cfg.Hooks["PostToolUseFailure"][0].Matcher)

	preRe := regexp.MustCompile(wantPre)
	postRe := regexp.MustCompile(wantPost)

	for _, match := range []string{"mcp__plugin_claude-nectere_nectere__nex_swarm_init", "mcp__nectere__nex_wait", "nex_board_post"} {
		hookReq(t, preRe.MatchString(match) && postRe.MatchString(match), "expected %q to match Pre/Post matchers", match)
	}
	for _, editTool := range []string{"Write", "Edit", "MultiEdit", "NotebookEdit", "Bash"} {
		hookReq(t, !preRe.MatchString(editTool) && postRe.MatchString(editTool), "expected %q to match Post only", editTool)
	}
	for _, reject := range []string{"mcp__fs__annex_delete", "annex_delete", "EditFile", "WriteFile", "mcp__other__nex_swarm_init"} {
		hookReq(t, !preRe.MatchString(reject) && !postRe.MatchString(reject), "expected %q to NOT match hooks.json matchers", reject)
	}
}
