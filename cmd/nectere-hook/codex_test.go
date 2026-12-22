package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func TestParseHookCLIAndDetectFormat(t *testing.T) {
	setupHookEnv(t)
	for _, tc := range []struct {
		args        []string
		wantFmt     string
		wantEvt     string
		wantVersion bool
	}{
		{[]string{"session-start"}, hookFormatAuto, "session-start", false},
		{[]string{"--format=codex", "user-prompt-submit"}, hookFormatCodex, "pre-invocation", false},
		{[]string{"--format=codex", "pre-model-request"}, hookFormatCodex, "pre-invocation", false},
		{[]string{"--format", "codex", "PreToolUse"}, hookFormatCodex, "pre-tool-use", false},
		{[]string{"post-tool-use", "-format=antigravity"}, hookFormatAntigravity, "post-tool-use", false},
		{[]string{"post-tool-use", "-format=" + activeconv.AntigravityHostID}, hookFormatAntigravity, "post-tool-use", false},
		{[]string{"post-tool-use", "-format=agy"}, hookFormatAntigravity, "post-tool-use", false},
		{[]string{"--format=codex"}, hookFormatCodex, "", false},
		{[]string{"--version"}, hookFormatAuto, "", true},
	} {
		f, e, rawEvt, v := parseHookCLI(tc.args)
		hookReq(t, f == tc.wantFmt && e == tc.wantEvt && v == tc.wantVersion, "parseHookCLI(%v) = (%q,%q,%q,%v), want (%q,%q,%v)", tc.args, f, e, rawEvt, v, tc.wantFmt, tc.wantEvt, tc.wantVersion)
	}

	t.Setenv("NECTERE_HOOK_FORMAT", "codex")
	f, e, _, _ := parseHookCLI([]string{"stop"})
	hookReq(t, f == hookFormatCodex && e == "stop", "env NECTERE_HOOK_FORMAT failed: (%q,%q)", f, e)

	for _, tc := range []struct {
		raw  string
		want string
	}{
		{`{"session_id":"s1","cwd":"/ws","hook_event_name":"SessionStart"}`, hookFormatCodex},
		{`{"tool_name":"Bash","tool_input":{"command":"ls"}}`, hookFormatCodex},
		{`{"conversationId":"c1","workspacePaths":["/ws"]}`, hookFormatAntigravity},
		{`{"conversationId":"c1","cwd":"/ws","transcript_path":"/tmp/t.jsonl","toolCall":{"name":"nex_work_report","args":{}}}`, hookFormatAntigravity},
		{`{}`, hookFormatAntigravity},
	} {
		got := detectHookFormat(hookFormatAuto, []byte(tc.raw))
		hookReq(t, got == tc.want, "detectHookFormat(%s) = %q, want %q", tc.raw, got, tc.want)
	}
}

func TestCodexPreToolUse_StampsAndVerifies(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	t.Setenv("NECTERE_DATA_DIR", baseDir)
	hmacKey, err := activeconv.LoadOrCreateHMACKey(baseDir)
	hookReq(t, err == nil && hmacKey != "", "load fixture HMAC key")
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: 41234, Token: "rt-tok", HMACKey: hmacKey, PID: os.Getpid()})

	// Non-Nectere tool passes through with allow and no updatedInput.
	nonNectere := handleHookWithFormat(hookFormatAuto, "pre-tool-use", []byte(`{
		"session_id":"codex-sess-1",
		"cwd":"/tmp/codex-ws",
		"hook_event_name":"PreToolUse",
		"tool_name":"Bash",
		"tool_use_id":"call_1",
		"tool_input":{"command":"go test ./..."}
	}`))
	hsoNon, _ := nonNectere["hookSpecificOutput"].(map[string]any)
	hookReq(t, hsoNon["hookEventName"] == "PreToolUse" && hsoNon["permissionDecision"] == "allow" && hsoNon["updatedInput"] == nil, "non-Nectere tool should allow without updating input")

	// Codex MCP direct tool (`mcp__nectere__nex_swarm_init`) preserves original args,
	// attaches signed _caller_* and workspace_uris (from cwd), and verifies offline.
	rawInit := []byte(`{
		"session_id":"codex-sess-init",
		"cwd":"/tmp/codex-ws",
		"hook_event_name":"PreToolUse",
		"tool_name":"mcp__nectere__nex_swarm_init",
		"tool_use_id":"call_2",
		"tool_input":{"goal":"implement codex driver","title":"Codex Swarm","_caller_root_conv_id":"spoof"}
	}`)
	res := handleHookWithFormat(hookFormatAuto, "", rawInit)
	hso, _ := res["hookSpecificOutput"].(map[string]any)
	upd, _ := hso["updatedInput"].(map[string]any)
	hookReq(t, hso["hookEventName"] == "PreToolUse" && hso["permissionDecision"] == "allow" && upd != nil, "Codex PreToolUse should allow and return updated input")
	hookReq(t, upd["goal"] == "implement codex driver" && upd["title"] == "Codex Swarm", "Codex PreToolUse should preserve the original goal and title")
	_, hasSpoof := upd[activeconv.CallerRootConvField]
	hookReq(t, !hasSpoof, "Codex PreToolUse should strip the spoofed root conversation field")
	uris, _ := upd["workspace_uris"].([]string)
	hookReq(t, len(uris) == 1 && uris[0] == "file:///tmp/codex-ws", "Codex PreToolUse should attach the workspace URI")
	cid, verified, err := activeconv.VerifyCallerWithFallback(hmacKey, "", time.Time{}, "mcp__nectere__nex_swarm_init", upd)
	hookReq(t, err == nil && verified && cid == "codex-sess-init", "Codex swarm-init caller verification: verified=%t caller_matches=%t error=%t", verified, cid == "codex-sess-init", err != nil)

	// Custom Codex MCP server prefix (`mcp__codex_nectere__nex_workspace`) with trusted root_session_id.
	resWS := handleHookWithFormat(hookFormatAuto, "pre-tool-use", []byte(`{
		"session_id":"codex-child",
		"root_session_id":"codex-root",
		"cwd":"/tmp/codex-ws",
		"tool_name":"mcp__codex_nectere__nex_workspace",
		"tool_input":{"action":"status","_caller_root_conv_id":"spoof"}
	}`))
	updWS := resWS["hookSpecificOutput"].(map[string]any)["updatedInput"].(map[string]any)
	hookReq(t, updWS[activeconv.CallerRootConvField] == "codex-root" && updWS["action"] == "status", "Codex workspace input should contain the trusted root and requested action")
	cid, verified, err = activeconv.VerifyCallerWithFallback(hmacKey, "", time.Time{}, "nex_workspace", updWS)
	hookReq(t, err == nil && verified && cid == "codex-child", "Codex workspace caller verification: verified=%t caller_matches=%t error=%t", verified, cid == "codex-child", err != nil)

	// Arbitrary mcp__.*nectere.* tool name with empty tool_input still receives signed updatedInput.
	resAny := handleHookWithFormat(hookFormatCodex, "pre-tool-use", []byte(`{
		"session_id":"codex-any",
		"tool_name":"mcp__custom-nectere-srv__status"
	}`))
	updAny := resAny["hookSpecificOutput"].(map[string]any)["updatedInput"].(map[string]any)
	cid, verified, err = activeconv.VerifyCallerWithFallback(hmacKey, "", time.Time{}, "status", updAny)
	hookReq(t, err == nil && verified && cid == "codex-any", "custom Codex MCP server caller verification: verified=%t caller_matches=%t error=%t", verified, cid == "codex-any", err != nil)

	// PreToolUse must NOT pollute updatedInput with synthetic file_path when tool_input has path/patch/input.
	resNoPollute := handleHookWithFormat(hookFormatAuto, "pre-tool-use", []byte(`{
		"session_id":"codex-nopollute",
		"cwd":"/tmp/codex-ws",
		"hook_event_name":"PreToolUse",
		"tool_name":"mcp__nectere__nex_blackboard_put",
		"tool_input":{"path":"docs/spec.md","patch":"*** Update File: a.go","input":"hello"}
	}`))
	updNP := resNoPollute["hookSpecificOutput"].(map[string]any)["updatedInput"].(map[string]any)
	_, hasSynthFilePath := updNP["file_path"]
	hookReq(t, !hasSynthFilePath && updNP["path"] == "docs/spec.md" && updNP["patch"] == "*** Update File: a.go" && updNP["input"] == "hello", "Codex PreToolUse should preserve path, patch and input without adding file_path")
	cid, verified, err = activeconv.VerifyCallerWithFallback(hmacKey, "", time.Time{}, "nex_blackboard_put", updNP)
	hookReq(t, err == nil && verified && cid == "codex-nopollute", "Codex blackboard caller verification: verified=%t caller_matches=%t error=%t", verified, cid == "codex-nopollute", err != nil)
}

func TestCodexLifecycle_SessionStartUserPromptPostToolStop(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	t.Setenv("NECTERE_DATA_DIR", baseDir)
	ws := t.TempDir()

	injectResp, _ := json.Marshal(map[string]any{
		"injectSteps": []map[string]any{
			{"systemMessage": map[string]any{"systemMessage": "<nectere_board_delta head=4>msg</nectere_board_delta>"}},
			{"systemMessage": map[string]any{"systemMessage": "", "metadata": map[string]any{"user_markdown": "> **[Open](sidecar://x)**"}}},
		},
	})
	port, hits, lastPath := startHookListener(t, string(injectResp))
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: "tok", PID: os.Getpid()})

	// Non-enrolled session fast-paths without dialing sidecar.
	ssSkip := handleHookWithFormat(hookFormatAuto, "session-start", []byte(`{"session_id":"codex-unknown","cwd":"/tmp/none"}`))
	piSkip := handleHookWithFormat(hookFormatAuto, "user-prompt-submit", []byte(`{"session_id":"codex-unknown","hook_event_name":"UserPromptSubmit"}`))
	hookReq(t, len(ssSkip) == 0 && len(piSkip) == 0 && hits.Load() == 0, "expected fast-path skip: hits=%d", hits.Load())

	// Enrolled session hits SessionStart and UserPromptSubmit and unwraps injectSteps -> additionalContext.
	hookReq(t, activeconv.WriteConvMeta(baseDir, "codex-enrolled", activeconv.Meta{
		SwarmID: "swm-codex", MemberName: "@w-codex", Role: "worker", Status: "active", BoardSeq: 2, LastSeenSeq: 1,
	}) == nil, "WriteConvMeta")

	ssOut := handleHookWithFormat(hookFormatAuto, "session-start", []byte(`{"session_id":"codex-enrolled","cwd":"`+ws+`","hook_event_name":"SessionStart"}`))
	ssHSO, _ := ssOut["hookSpecificOutput"].(map[string]any)
	ssContext, _ := ssHSO["additionalContext"].(string)
	hookReq(t, ssHSO["hookEventName"] == "SessionStart" && strings.Contains(ssContext, "<nectere_board_delta"), "SessionStart should return the board delta")

	upsOut := handleHookWithFormat(hookFormatAuto, "user-prompt-submit", []byte(`{"session_id":"codex-enrolled","prompt":"continue","hook_event_name":"UserPromptSubmit"}`))
	upsHSO, _ := upsOut["hookSpecificOutput"].(map[string]any)
	hookReq(t, upsHSO["hookEventName"] == "UserPromptSubmit" && upsHSO["additionalContext"] == "<nectere_board_delta head=4>msg</nectere_board_delta>", "UserPromptSubmit should return the board delta")

	// PreModelRequest preserves hookEventName=PreModelRequest via parseHookCLI -> handleHookWithFormat and JSON hook_event_name.
	cliFmt, cliEvt, cliRawEvt, cliVer := parseHookCLI([]string{"--format=codex", "pre-model-request"})
	hookReq(t, cliFmt == hookFormatCodex && cliEvt == "pre-invocation" && cliRawEvt == "pre-model-request" && !cliVer, "parseHookCLI pre-model-request: (%q,%q,%q,%v)", cliFmt, cliEvt, cliRawEvt, cliVer)
	pmrCLI := handleHookWithFormat(cliFmt, cliRawEvt, []byte(`{"session_id":"codex-enrolled"}`))
	pmrCLIHSO, _ := pmrCLI["hookSpecificOutput"].(map[string]any)
	hookReq(t, pmrCLIHSO["hookEventName"] == "PreModelRequest" && pmrCLIHSO["additionalContext"] == "<nectere_board_delta head=4>msg</nectere_board_delta>", "CLI PreModelRequest should return the board delta")

	pmrJSON := handleHookWithFormat(hookFormatAuto, "", []byte(`{"session_id":"codex-enrolled","hook_event_name":"PreModelRequest"}`))
	pmrJSONHSO, _ := pmrJSON["hookSpecificOutput"].(map[string]any)
	hookReq(t, pmrJSONHSO["hookEventName"] == "PreModelRequest" && pmrJSONHSO["additionalContext"] == "<nectere_board_delta head=4>msg</nectere_board_delta>", "JSON PreModelRequest should return the board delta")
	hookReq(t, hits.Load() == 4, "expected 4 sidecar hits, got %d", hits.Load())

	// Stop loop guard (`stop_hook_active: true`) and abnormal reason skip sidecar.
	hookReq(t, len(handleHookWithFormat(hookFormatAuto, "stop", []byte(`{"session_id":"codex-enrolled","stop_hook_active":true}`))) == 0, "stop_hook_active must skip")
	hookReq(t, len(handleHookWithFormat(hookFormatAuto, "stop", []byte(`{"session_id":"codex-enrolled","termination_reason":"cancelled"}`))) == 0, "cancelled stop must skip")
	hookReq(t, hits.Load() == 4, "stop guards must not hit sidecar")

	// Stop block translation: sidecar `decision: "continue"` -> Codex `decision: "block"`.
	stopPort, stopHits, stopPath := startHookListener(t, `{"decision":"continue","reason":"Finish leased task t5 first"}`)
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: stopPort, Token: "tok", PID: os.Getpid()})
	stopOut := handleHookWithFormat(hookFormatAuto, "stop", []byte(`{"session_id":"codex-enrolled","stop_hook_active":false,"hook_event_name":"Stop"}`))
	hookReq(t, stopHits.Load() == 1 && stopPath.Load() == "/api/hooks/stop" && stopOut["decision"] == "block" && stopOut["reason"] == "Finish leased task t5 first", "Codex Stop: calls=%d response_fields=%d, expected one call and a blocking decision", stopHits.Load(), len(stopOut))

	// PostToolUse: unmarked workspace skips, errored tool_response skips, apply_patch on marked workspace hits sidecar and emits additionalContext.
	ptuPort, ptuHits, ptuPath := startHookListener(t, `{"overwriteResult":"Peer @w2 claimed internal/foo.go"}`)
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: ptuPort, Token: "tok", PID: os.Getpid()})

	patchPayload := func(errFlag bool) []byte {
		tr := any("Patched pkg/a.go")
		if errFlag {
			tr = map[string]any{"is_error": true, "error": "patch failed"}
		}
		b, _ := json.Marshal(map[string]any{
			"session_id":      "codex-enrolled",
			"cwd":             ws,
			"hook_event_name": "PostToolUse",
			"tool_name":       "apply_patch",
			"tool_input":      map[string]any{"patch": "*** Begin Patch\n*** Update File: pkg/a.go\n@@\n-a\n+b"},
			"tool_response":   tr,
		})
		return b
	}
	hookReq(t, len(handleHookWithFormat(hookFormatAuto, "post-tool-use", patchPayload(false))) == 0 && ptuHits.Load() == 0, "unmarked ws must skip")

	normWS := activeconv.NormalizeWorkspaceKey(ws)
	hookReq(t, activeconv.WriteWorkspaceMarker(baseDir, normWS, activeconv.WorkspaceMarker{WSKey: normWS, Version: 1, BusSeq: 1, ActiveSwarms: 1}) == nil, "WriteWorkspaceMarker")
	hookReq(t, len(handleHookWithFormat(hookFormatAuto, "post-tool-use", patchPayload(true))) == 0 && ptuHits.Load() == 0, "errored tool_response must skip")

	ptuOut := handleHookWithFormat(hookFormatAuto, "post-tool-use", patchPayload(false))
	ptuHSO, _ := ptuOut["hookSpecificOutput"].(map[string]any)
	hookReq(t, ptuHits.Load() == 1 && ptuPath.Load() == "/api/hooks/post-tool-use" && ptuHSO["hookEventName"] == "PostToolUse" && ptuHSO["additionalContext"] == "Peer @w2 claimed internal/foo.go", "Codex PostToolUse: calls=%d response_fields=%d, expected one call and the fixture advisory", ptuHits.Load(), len(ptuHSO))

	// Raw string tool_input on apply_patch, write_file/edit_file, and shell_command (mutating vs read-only).
	rawApply := handleHookWithFormat(hookFormatAuto, "post-tool-use", []byte(`{
		"session_id":"codex-enrolled",
		"cwd":"`+ws+`",
		"hook_event_name":"PostToolUse",
		"tool_name":"apply_patch",
		"tool_input":"*** Begin Patch\n*** Add File: pkg/new.go\n+package pkg"
	}`))
	rawApplyHSO, _ := rawApply["hookSpecificOutput"].(map[string]any)
	hookReq(t, rawApplyHSO["additionalContext"] == "Peer @w2 claimed internal/foo.go", "raw apply_patch input should return the fixture advisory")

	for _, tc := range []struct {
		name    string
		payload string
		wantHit bool
	}{
		{"write_file", `{"session_id":"codex-enrolled","cwd":"` + ws + `","tool_name":"write_file","tool_input":{"file_path":"pkg/w.go"}}`, true},
		{"edit_file", `{"session_id":"codex-enrolled","cwd":"` + ws + `","tool_name":"edit_file","tool_input":{"path":"pkg/e.go"}}`, true},
		{"shell_redirect", `{"session_id":"codex-enrolled","cwd":"` + ws + `","tool_name":"shell_command","tool_input":{"command":"echo ok > pkg/s.go"}}`, true},
		{"shell_sed", `{"session_id":"codex-enrolled","tool_name":"shell_command","tool_input":{"workdir":"` + ws + `","command":"sed -i 's/a/b/' pkg/sed.go"}}`, true},
		{"shell_readonly", `{"session_id":"codex-enrolled","cwd":"` + ws + `","tool_name":"shell_command","tool_input":{"command":"go test ./..."}}`, false},
	} {
		before := ptuHits.Load()
		got := handleHookWithFormat(hookFormatAuto, "post-tool-use", []byte(tc.payload))
		if tc.wantHit {
			hso, _ := got["hookSpecificOutput"].(map[string]any)
			hookReq(t, ptuHits.Load() == before+1 && hso["additionalContext"] == "Peer @w2 claimed internal/foo.go", "%s: calls=%d response_fields=%d, expected one call and the fixture advisory", tc.name, ptuHits.Load()-before, len(hso))
		} else {
			hookReq(t, ptuHits.Load() == before && len(got) == 0, "%s: fast-path skip got %d calls and %d response fields", tc.name, ptuHits.Load()-before, len(got))
		}
	}

	// Ensure Antigravity camelCase format remains completely intact under auto-detection.
	agyPort, agyHits, _ := startHookListener(t, `{"decision":"continue","reason":"keep working"}`)
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: agyPort, Token: "tok", PID: os.Getpid()})
	aStop := handleHookWithFormat(hookFormatAuto, "stop", []byte(`{"conversationId":"codex-enrolled","terminationReason":"NO_TOOL_CALL"}`))
	hookReq(t, agyHits.Load() == 1 && aStop["decision"] == "continue" && aStop["reason"] == "keep working", "antigravity regression: %v", aStop)
	_ = filepath.Base(lastPath.Load().(string))
}
