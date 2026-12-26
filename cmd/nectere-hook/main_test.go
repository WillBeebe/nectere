package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func hookReq(t *testing.T, cond bool, format string, args ...any) {
	t.Helper()
	if !cond {
		t.Fatalf(format, args...)
	}
}

func hookTC(name string, args map[string]any) *struct {
	ID   string         `json:"id"`
	Name string         `json:"name"`
	Args map[string]any `json:"args"`
} {
	return &struct {
		ID   string         `json:"id"`
		Name string         `json:"name"`
		Args map[string]any `json:"args"`
	}{Name: name, Args: args}
}

func setupHookEnv(t *testing.T) (baseDir, rtPath string) {
	t.Helper()
	home := t.TempDir()
	baseDir = filepath.Join(home, ".gemini", "antigravity", "plugin_data", "nectere")
	rtPath = filepath.Join(baseDir, "runtime.json")
	hookReq(t, os.MkdirAll(baseDir, 0o700) == nil, "mkdir baseDir")
	t.Setenv("HOME", home)
	t.Setenv("CODEX_HOME", filepath.Join(home, ".codex"))
	// Keep PLUGIN_DATA as the Antigravity default. Codex tests set their data dir after setup.
	t.Setenv("NECTERE_DATA_DIR", "")
	t.Setenv("PLUGIN_DATA", baseDir)
	t.Setenv("PLUGIN_ROOT", "") // Disable the Codex daemon startup fallback.
	t.Setenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR", "")
	t.Setenv("NECTERE_RUNTIME_FILE", "")
	t.Setenv("ANTIGRAVITY_DAG_RUNTIME_FILE", "")
	t.Setenv("NECTERE_HOOK_FORMAT", "")
	t.Setenv("NECTERE_WORKSPACE_TRACK_SOLO", "")
	t.Setenv("NECTERE_FILE_LENGTH_ADVISORIES", "")
	clearHostDetectEnv(t)
	return baseDir, rtPath
}

// clearHostDetectEnv clears the env vars host auto-detection reads so the
// suite behaves the same when run from inside Claude Code or OpenCode.
func clearHostDetectEnv(t *testing.T) {
	t.Helper()
	for _, k := range append(append([]string{}, claudeHookEnvKeys...), openCodeHookEnvKeys...) {
		t.Setenv(k, "")
	}
}

func writeRuntimeJSON(t *testing.T, path string, rt activeconv.RuntimeInfo) {
	t.Helper()
	hookReq(t, os.MkdirAll(filepath.Dir(path), 0o700) == nil, "mkdir runtime dir")
	raw, err := json.Marshal(rt)
	hookReq(t, err == nil, "marshal runtime fixture")
	hookReq(t, os.WriteFile(path, raw, 0o600) == nil, "write runtime fixture")
}

func startHookListener(t *testing.T, body string) (port int, hits *atomic.Int64, lastPath *atomic.Value) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	hookReq(t, err == nil, "listen: %v", err)
	port = ln.Addr().(*net.TCPAddr).Port
	hits = &atomic.Int64{}
	lastPath = &atomic.Value{}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			hits.Add(1)
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetDeadline(time.Now().Add(2 * time.Second))
				line, _ := bufio.NewReader(c).ReadString('\n')
				if f := strings.Fields(line); len(f) >= 2 {
					lastPath.Store(f[1])
				}
				_, _ = fmt.Fprintf(c, "HTTP/1.0 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
			}(conn)
		}
	}()
	return port, hits, lastPath
}

func TestHookEnvIsolatesInheritedDiscovery(t *testing.T) {
	inheritedHome := t.TempDir()
	inheritedCodexHome := filepath.Join(inheritedHome, "codex")
	inheritedData := filepath.Join(inheritedHome, "data")
	inheritedPluginData := filepath.Join(inheritedHome, "plugin-data")
	inheritedExecutableData := filepath.Join(inheritedHome, "executable-data")
	inheritedRuntime := filepath.Join(inheritedHome, "explicit-runtime.json")
	inheritedLegacyRuntime := filepath.Join(inheritedHome, "legacy-runtime.json")
	t.Setenv("HOME", inheritedHome)
	t.Setenv("CODEX_HOME", inheritedCodexHome)
	t.Setenv("NECTERE_DATA_DIR", inheritedData)
	t.Setenv("PLUGIN_DATA", inheritedPluginData)
	t.Setenv("PLUGIN_ROOT", filepath.Join(inheritedHome, "plugin"))
	t.Setenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR", inheritedExecutableData)
	t.Setenv("NECTERE_RUNTIME_FILE", inheritedRuntime)
	t.Setenv("ANTIGRAVITY_DAG_RUNTIME_FILE", inheritedLegacyRuntime)
	t.Setenv("NECTERE_HOOK_FORMAT", hookFormatCodex)
	t.Setenv("NECTERE_WORKSPACE_TRACK_SOLO", "1")

	const convID = "inherited-conversation"
	decoy := activeconv.RuntimeInfo{Port: 1001, Token: "inherited-fixture-token", PID: os.Getpid()}
	writeRuntimeJSON(t, inheritedRuntime, decoy)
	writeRuntimeJSON(t, inheritedLegacyRuntime, decoy)
	for _, dir := range []string{
		inheritedData,
		inheritedPluginData,
		inheritedExecutableData,
		filepath.Join(inheritedCodexHome, "plugin_data", "codex-nectere"),
		filepath.Join(inheritedHome, ".gemini", "antigravity", "plugin_data", "nectere"),
		activeconv.DefaultCodexDataDir(inheritedHome),
	} {
		writeRuntimeJSON(t, filepath.Join(dir, "runtime.json"), decoy)
		hookReq(t, activeconv.WriteConvMeta(dir, convID, activeconv.Meta{SwarmID: "inherited-swarm", Status: "active"}) == nil,
			"write inherited conversation fixture")
	}

	t.Run("isolated environment", func(t *testing.T) {
		_, rtPath := setupHookEnv(t)
		for _, in := range []hookInput{{}, {codex: true}} {
			rt, _, err := in.discoverRuntime()
			hookReq(t, rt == nil && errors.Is(err, os.ErrNotExist), "inherited runtime available with codex=%t", in.codex)
		}
		_, enrolled := lookupActiveConv(convID)
		hookReq(t, !enrolled, "inherited conversation metadata available")
		format, _, _, _ := parseHookCLI(nil)
		hookReq(t, format == hookFormatAuto, "inherited hook format affected CLI defaults")
		hookReq(t, os.Getenv("PLUGIN_ROOT") == "", "inherited plugin root available for daemon startup")
		hookReq(t, os.Getenv("NECTERE_WORKSPACE_TRACK_SOLO") == "", "inherited solo workspace tracking enabled")

		writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: 1002, Token: "isolated-fixture-token", PID: os.Getpid()})
		t.Setenv("NECTERE_RUNTIME_FILE", rtPath)
		for _, in := range []hookInput{{}, {codex: true}} {
			rt, path, err := in.discoverRuntime()
			hookReq(t, err == nil && path == rtPath && rt.Port == 1002, "fixture runtime override ignored with codex=%t", in.codex)
		}
	})
}

func TestPreToolUse_StampsDirectAndLazyMCPCalls(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	hmacKey, err := activeconv.LoadOrCreateHMACKey(baseDir)
	hookReq(t, err == nil && hmacKey != "", "load fixture HMAC key")
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: 41234, Token: "rt-tok", HMACKey: hmacKey, PID: os.Getpid()})

	// Non-nectere calls pass through without overwrite.
	for _, tc := range []struct {
		name string
		args map[string]any
	}{
		{"call_mcp_tool", map[string]any{"ServerName": "other_mcp", "ToolName": "do_thing"}},
		{"run_command", map[string]any{"CommandLine": "echo hi"}},
	} {
		res := handleHook("pre-tool-use", hookInput{ConversationID: "conv-1", StepIdx: 3, ToolCall: hookTC(tc.name, tc.args)})
		hookReq(t, res["decision"] == "allow" && res["overwrite"] == nil, "%s should allow without an overwrite", tc.name)
	}

	// Lazy call strips ServerName wrapping, preserves args, signs inner Arguments, and attaches workspace_uris.
	lazy := handleHook("pre-tool-use", hookInput{
		ConversationID: "conv-lazy",
		WorkspacePaths: []string{"/tmp/ws-a"},
		StepIdx:        7,
		ToolCall: hookTC("call_mcp_tool", map[string]any{
			"ServerName": "nectere_nectere",
			"ToolName":   "nex_swarm_init",
			"Arguments":  map[string]any{"goal": "build", "existing": 1},
		}),
	})
	owLazy, _ := lazy["overwrite"].(map[string]any)
	nested, _ := owLazy["Arguments"].(map[string]any)
	hookReq(t, lazy["decision"] == "allow" && nested != nil && nested["goal"] == "build" && nested["existing"] == 1, "lazy call should allow and preserve nested arguments")
	uris, _ := nested["workspace_uris"].([]string)
	hookReq(t, len(uris) == 1 && uris[0] == "file:///tmp/ws-a", "lazy call should attach the workspace URI")
	cid, verified, err := activeconv.VerifyCallerWithFallback(hmacKey, "", time.Time{}, "nex_swarm_init", nested)
	hookReq(t, err == nil && verified && cid == "conv-lazy", "lazy caller verification failed")

	// Existing workspace_uris is preserved; namespaced server matches too.
	ns := handleHook("pre-tool-use", hookInput{
		ConversationID: "conv-ns",
		WorkspacePaths: []string{"/tmp/ws-b"},
		StepIdx:        2,
		ToolCall: hookTC("call_mcp_tool", map[string]any{
			"ServerName": "custom_nectere",
			"ToolName":   "nex_swarm_init",
			"Arguments":  map[string]any{"workspace_uris": []string{"file:///keep"}},
		}),
	})
	nsArgs := ns["overwrite"].(map[string]any)["Arguments"].(map[string]any)
	hookReq(t, fmt.Sprint(nsArgs["workspace_uris"]) == "[file:///keep]", "overwrite should preserve the supplied workspace URI")

	// Direct MCP tool stamps flat overwrite map with normalized tool name signature.
	direct := handleHook("pre-tool-use", hookInput{
		ConversationID: "conv-dir",
		StepIdx:        11,
		ToolCall:       hookTC("mcp_nectere_nectere_nex_work_report", map[string]any{"task_name": "t1"}),
	})
	owDir := direct["overwrite"].(map[string]any)
	cid, verified, err = activeconv.VerifyCallerWithFallback(hmacKey, "", time.Time{}, "nex_work_report", owDir)
	hookReq(t, err == nil && verified && cid == "conv-dir", "direct caller verification failed")
}

func TestFastPathNonSwarmAndStopLoopPrevention(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	port, hits, _ := startHookListener(t, `{"decision":"allow"}`)
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: "tok", PID: os.Getpid()})

	// Non-enrolled or guarded calls never dial the sidecar.
	for _, tc := range []struct {
		event string
		in    hookInput
	}{
		{"session-start", hookInput{ConversationID: "unknown-conv"}},
		{"pre-invocation", hookInput{ConversationID: "unknown-conv"}},
		{"session-start", hookInput{ConversationID: activeconv.ExecConvID("swm-1", "w1")}},
		{"session-start", hookInput{ConversationID: "comlink:swm-1:w1"}},
		{"stop", hookInput{ConversationID: "conv-active", ContinuationActive: true, TerminationReason: "NO_TOOL_CALL"}},
		{"stop", hookInput{ConversationID: "conv-active", TerminationReason: "MAX_STEPS"}},
		{"stop", hookInput{ConversationID: "unknown-conv", TerminationReason: "NO_TOOL_CALL"}},
		{"unknown-event", hookInput{ConversationID: "conv-active"}},
	} {
		out := handleHook(tc.event, tc.in)
		hookReq(t, len(out) == 0, "%s expected empty fast-path, got %d fields", tc.event, len(out))
	}
	hookReq(t, hits.Load() == 0, "expected 0 hits on fast paths, got %d", hits.Load())

	// Enrolled active conv with unread deltas hits session-start, pre-invocation, and clean stop.
	hookReq(t, activeconv.WriteConvMeta(baseDir, "conv-active", activeconv.Meta{
		SwarmID: "swm-1", Status: "active", BoardSeq: 2, LastSeenSeq: 1,
	}) == nil, "WriteConvMeta")
	for _, tc := range []struct {
		event string
		in    hookInput
	}{
		{"session-start", hookInput{ConversationID: "conv-active"}},
		{"pre-invocation", hookInput{ConversationID: "conv-active"}},
		{"stop", hookInput{ConversationID: "conv-active", TerminationReason: "NO_TOOL_CALL"}},
	} {
		out := handleHook(tc.event, tc.in)
		hookReq(t, out["decision"] == "allow", "%s expected an allow response", tc.event)
	}
	hookReq(t, hits.Load() == 3, "hits=%d, want 3", hits.Load())
}

func TestPreInvocation_WatermarkFastPathAndLegacyFallback(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	port, hits, _ := startHookListener(t, `{"hookSpecificOutput":{"additionalContext":"delta"}}`)
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: "tok", PID: os.Getpid()})

	for i, tc := range []struct {
		id   string
		meta activeconv.Meta
		hits int64
	}{
		{"c-caught-up", activeconv.Meta{SwarmID: "s1", Status: "active", BoardSeq: 5, LastSeenSeq: 5}, 0},
		{"c-unread", activeconv.Meta{SwarmID: "s1", Status: "active", BoardSeq: 6, LastSeenSeq: 5}, 1},
		{"c-pending", activeconv.Meta{SwarmID: "s1", Status: "active", BoardSeq: 5, LastSeenSeq: 5, HasPendingAction: true}, 2},
		{"c-legacy", activeconv.Meta{SwarmID: "s1", Status: "active", BoardSeq: 0, LastSeenSeq: 0}, 3},
	} {
		hookReq(t, activeconv.WriteConvMeta(baseDir, tc.id, tc.meta) == nil, "write %s", tc.id)
		out := handleHook("pre-invocation", hookInput{ConversationID: tc.id})
		hookReq(t, (len(out) > 0) == (i > 0) && hits.Load() == tc.hits, "%s hits=%d want=%d response fields=%d", tc.id, hits.Load(), tc.hits, len(out))
	}
}

func TestDiscoverRuntimeShortCircuitAndRestartSafeHMAC(t *testing.T) {
	_, rtPath := setupHookEnv(t)
	altDir := t.TempDir()
	altPath := filepath.Join(altDir, "runtime.json")
	overridePath := filepath.Join(t.TempDir(), "override.json")

	writeRuntimeJSON(t, altPath, activeconv.RuntimeInfo{Port: 1001, Token: "alt", PID: os.Getpid()})
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: 1002, Token: "plugin", PID: os.Getpid()})
	writeRuntimeJSON(t, overridePath, activeconv.RuntimeInfo{Port: 1003, Token: "override", PID: os.Getpid()})
	t.Setenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR", altDir)
	t.Setenv("NECTERE_RUNTIME_FILE", overridePath)

	rt, p, err := activeconv.DiscoverRuntime()
	hookReq(t, err == nil && p == overridePath && rt.Port == 1003 && rt.Token == "override", "explicit override did not select the expected runtime fixture")
	t.Setenv("NECTERE_RUNTIME_FILE", "")
	rt, p, err = activeconv.DiscoverRuntime()
	hookReq(t, err == nil && p == rtPath && rt.Port == 1002, "PLUGIN_DATA did not select the expected runtime fixture")

	keyDir := t.TempDir()
	k1, err := activeconv.LoadOrCreateHMACKey(keyDir)
	hookReq(t, err == nil && k1 != "", "load initial HMAC key")
	info, err := os.Stat(filepath.Join(keyDir, "hmac.key"))
	hookReq(t, err == nil, "stat fixture HMAC key")
	hookReq(t, info.Mode().Perm() == 0o600, "hmac.key perm=%v, want 0600", info.Mode().Perm())
	k2, err := activeconv.LoadOrCreateHMACKey(keyDir)
	hookReq(t, err == nil && k2 == k1, "HMAC key should persist across reloads")
	hookReq(t, (&activeconv.RuntimeInfo{Token: "tok-fallback"}).EffectiveHMACKey() == "tok-fallback", "EffectiveHMACKey fallback")

	cur := activeconv.RuntimeInfo{Port: 1002, Token: "tok-v1", HMACKey: k1}
	now := time.Now().UTC()
	prevTok, prevExp := activeconv.RotateRuntimeTokens(&cur, "tok-v2", now)
	hookReq(t, prevTok == "tok-v1", "rotation should retain the prior token")
	hookReq(t, prevExp.After(now), "rotation should set a future expiry, got offset %v", prevExp.Sub(now))

	oldSig := activeconv.SignCaller("tok-v1", "conv-r", 4, "nex_board_post")
	mkArgs := func() map[string]any {
		return map[string]any{activeconv.CallerConvField: "conv-r", activeconv.CallerStepField: 4, activeconv.CallerSigField: oldSig}
	}
	_, ok, err := activeconv.VerifyCallerWithFallback("tok-v2", prevTok, prevExp, "nex_board_post", mkArgs())
	hookReq(t, err == nil && ok, "grace fallback verification failed")
	for _, tc := range []struct {
		prevTok string
		exp     time.Time
		label   string
	}{
		{prevTok, time.Time{}, "zero expiry"},
		{prevTok, now.Add(-time.Second), "expired fallback"},
		{"wrong-tok", prevExp, "wrong fallback"},
	} {
		_, ok, err = activeconv.VerifyCallerWithFallback("tok-v2", tc.prevTok, tc.exp, "nex_board_post", mkArgs())
		hookReq(t, !ok && errors.Is(err, activeconv.ErrInvalidCallerSig), "%s must fail with an invalid signature error", tc.label)
	}
}

func TestShardedActiveConvMeta_PreInvocationMultiSwarmAndO1(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	port, hits, _ := startHookListener(t, `{"hookSpecificOutput":{"additionalContext":"multi"}}`)
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: "tok", PID: os.Getpid()})

	// Caught up across multiple swarms -> skip.
	hookReq(t, activeconv.WriteConvMeta(baseDir, "m-caught", activeconv.Meta{
		SwarmID: "s1", Status: "active",
		Swarms: []activeconv.SwarmMetaEntry{
			{SwarmID: "s1", Status: "active", BoardSeq: 5, RelevantBoardSeq: 4, LastSeenSeq: 4},
			{SwarmID: "s2", Status: "active", BoardSeq: 9, RelevantBoardSeq: 7, LastSeenSeq: 7},
		},
	}) == nil, "write m-caught")
	hookReq(t, len(handleHook("pre-invocation", hookInput{ConversationID: "m-caught"})) == 0 && hits.Load() == 0, "multi caught up must skip")

	// Cases that MUST hit sidecar: unread delta, pending action, LastSeenSeq=0, BoardSeq=0.
	mustHit := []struct {
		id   string
		meta activeconv.Meta
	}{
		{"m-unread", activeconv.Meta{Swarms: []activeconv.SwarmMetaEntry{{SwarmID: "s1", BoardSeq: 5, RelevantBoardSeq: 5, LastSeenSeq: 4}}}},
		{"m-pending", activeconv.Meta{Swarms: []activeconv.SwarmMetaEntry{{SwarmID: "s1", BoardSeq: 5, RelevantBoardSeq: 4, LastSeenSeq: 4, HasPendingAction: true}}}},
		{"m-zero-seen", activeconv.Meta{Swarms: []activeconv.SwarmMetaEntry{{SwarmID: "s1", BoardSeq: 5, RelevantBoardSeq: 0, LastSeenSeq: 0}}}},
		{"m-zero-board", activeconv.Meta{Swarms: []activeconv.SwarmMetaEntry{{SwarmID: "s1", BoardSeq: 0, RelevantBoardSeq: 0, LastSeenSeq: 2}}}},
	}
	for i, tc := range mustHit {
		hookReq(t, activeconv.WriteConvMeta(baseDir, tc.id, tc.meta) == nil, "write %s", tc.id)
		out := handleHook("pre-invocation", hookInput{ConversationID: tc.id})
		hookReq(t, len(out) > 0 && hits.Load() == int64(i+1), "%s expected hit #%d, got hits=%d response fields=%d", tc.id, i+1, hits.Load(), len(out))
	}

	// Corrupt sibling shard does not poison valid conv read; RemoveConvMeta prevents resurrection.
	hookReq(t, os.WriteFile(filepath.Join(activeconv.ShardsDir(baseDir), "deadbeef.json"), []byte("{corrupt"), 0o600) == nil, "write corrupt sibling")
	got, ok, err := activeconv.ReadConvMeta(baseDir, "m-caught")
	hookReq(t, err == nil && ok && len(got.Swarms) == 2, "corrupt sibling broke read: ok=%v err=%v", ok, err)
	hookReq(t, activeconv.RemoveConvMeta(baseDir, "m-caught") == nil, "RemoveConvMeta")
	_, ok, err = activeconv.ReadConvMeta(baseDir, "m-caught")
	hookReq(t, err == nil && !ok, "removed shard resurrected")
}

func TestWorkspaceHooks_FastPathsPostToolUseAndPreToolUse(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	hmacKey, err := activeconv.LoadOrCreateHMACKey(baseDir)
	hookReq(t, err == nil, "hmac key")
	port, hits, lastPath := startHookListener(t, `{"overwriteResult":"ws-injected"}`)
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: "tok", HMACKey: hmacKey, PID: os.Getpid()})

	ws := t.TempDir()
	wsFile := filepath.Join(ws, "a.go")

	// Unmarked workspace skips PostToolUse cleanly (0 hits).
	out := handleHook("post-tool-use", hookInput{ConversationID: "c1", WorkspacePaths: []string{ws}, ToolCall: hookTC("edit_file", map[string]any{"Path": wsFile})})
	hookReq(t, len(out) == 0 && hits.Load() == 0, "unmarked post-tool-use must skip, got hits=%d response fields=%d", hits.Load(), len(out))

	// Enable workspace marker BEFORE testing lines 210-219 PostToolUse skip guards so !hasWorkspaceMarker cannot mask them.
	normWS := activeconv.NormalizeWorkspaceKey(ws)
	hookReq(t, activeconv.WriteWorkspaceMarker(baseDir, normWS, activeconv.WorkspaceMarker{WSKey: normWS, Version: 1, BusSeq: 2, ActiveSwarms: 1}) == nil, "WriteWorkspaceMarker")

	for i, in := range []hookInput{
		{ConversationID: "c1", WorkspacePaths: []string{ws}},
		{ConversationID: activeconv.ExecConvID("swm-1", "w1"), WorkspacePaths: []string{ws}, ToolCall: hookTC("edit_file", map[string]any{"Path": wsFile})},
		{ConversationID: "comlink:swm-1:w1", WorkspacePaths: []string{ws}, ToolCall: hookTC("edit_file", map[string]any{"Path": wsFile})},
		{ConversationID: "c1", WorkspacePaths: []string{ws}, Error: "failed", ToolCall: hookTC("edit_file", map[string]any{"Path": wsFile})},
		{ConversationID: "c1", WorkspacePaths: []string{ws}, ToolCall: hookTC("edit_file", map[string]any{"Content": "x"})},
		{ConversationID: "c1", WorkspacePaths: []string{ws}, ToolCall: hookTC("edit_file", map[string]any{"Path": "/home/user/.gemini/antigravity/brain/notes.md"})},
		{ConversationID: "c1", WorkspacePaths: []string{ws}, ToolCall: hookTC("edit_file", map[string]any{"Path": ws + "-sibling/a.go"})},
	} {
		skipOut := handleHook("post-tool-use", in)
		hookReq(t, len(skipOut) == 0, "marked post-tool-use guard %d should return an empty response", i+1)
	}
	hookReq(t, hits.Load() == 0, "expected 0 post-tool-use hits across marked guards, got %d", hits.Load())

	// Marked workspace enables post-tool-use AND pre-invocation catch-up / bump checks.
	out = handleHook("post-tool-use", hookInput{ConversationID: "c-ws", WorkspacePaths: []string{ws}, ToolCall: hookTC("write_file", map[string]any{"TargetFile": wsFile})})
	hookReq(t, out["overwriteResult"] == "ws-injected", "marked post-tool-use should return the fixture overwrite")

	prevHits := hits.Load()
	_ = handleHook("pre-invocation", hookInput{ConversationID: "c-ws", WorkspacePaths: []string{ws}})
	hookReq(t, hits.Load() == prevHits+1, "unread marker must trigger pre-invocation")
	hookReq(t, activeconv.WriteWorkspaceSeen(baseDir, "c-ws", activeconv.WorkspaceSeen{ConversationID: "c-ws", Versions: map[string]uint64{normWS: 1}, BusSeqs: map[string]uint64{normWS: 2}}) == nil, "WriteWorkspaceSeen")
	_ = handleHook("pre-invocation", hookInput{ConversationID: "c-ws", WorkspacePaths: []string{ws}})
	hookReq(t, hits.Load() == prevHits+1, "caught-up marker must skip pre-invocation")
	hookReq(t, activeconv.WriteWorkspaceMarker(baseDir, normWS, activeconv.WorkspaceMarker{WSKey: normWS, Version: 2, BusSeq: 3, ActiveSwarms: 1}) == nil, "bump marker")
	_ = handleHook("pre-invocation", hookInput{ConversationID: "c-ws", WorkspacePaths: []string{ws}})
	hookReq(t, hits.Load() == prevHits+2, "bumped marker must re-trigger pre-invocation")

	// Env override tracks solo edits even after marker removal across all supported arg keys.
	hookReq(t, activeconv.RemoveWorkspaceMarker(baseDir, normWS) == nil, "RemoveWorkspaceMarker")
	t.Setenv("NECTERE_WORKSPACE_TRACK_SOLO", "1")
	for _, key := range []string{"Path", "TargetFile", "file_path", "path"} {
		out := handleHook("post-tool-use", hookInput{ConversationID: "c1", WorkspacePaths: []string{ws}, ToolCall: hookTC("edit_file", map[string]any{key: wsFile})})
		hookReq(t, out["overwriteResult"] == "ws-injected" && lastPath.Load() == "/api/hooks/post-tool-use", "solo tracking failed for path key %s", key)
	}
	t.Setenv("NECTERE_WORKSPACE_TRACK_SOLO", "")

	// PreToolUse _caller_root_conv_id anti-spoofing (lazy + direct, signed + unsigned, ws + non-ws).
	for _, tc := range []struct {
		conv, root, tool, want string
		keep                   bool
	}{
		{"child", "trusted-root", "nex_workspace", "trusted-root", true},
		{"child", "", "nex_workspace", "", false},
		{"child", "trusted-root", "nex_swarm_init", "", false},
		{"", "", "nex_workspace", "", false},
	} {
		out := handleHook("pre-tool-use", hookInput{
			ConversationID: tc.conv, RootConversationID: tc.root, StepIdx: 1,
			ToolCall: hookTC("call_mcp_tool", map[string]any{"ServerName": "nectere", "ToolName": tc.tool, "Arguments": map[string]any{activeconv.CallerRootConvField: "spoof", "goal": "x"}}),
		})
		nested := out["overwrite"].(map[string]any)["Arguments"].(map[string]any)
		v, exists := nested[activeconv.CallerRootConvField]
		hookReq(t, (!tc.keep && !exists) || (tc.keep && exists && v == tc.want), "lazy(%s,%s) returned an unexpected root conversation field", tc.conv, tc.tool)
	}

	for _, tc := range []struct {
		conv, root, tool string
		ws               []string
		want             string
	}{
		{"child", "trusted-root", "nex_workspace", []string{ws}, "trusted-root"},
		{"child", "", "mcp_nectere_nectere_nex_workspace", nil, ""},
		{"child", "trusted-root", "nex_board_post", nil, ""},
		{"", "", "nex_workspace", nil, ""},
	} {
		ow := handleHook("pre-tool-use", hookInput{
			ConversationID: tc.conv, RootConversationID: tc.root, WorkspacePaths: tc.ws, StepIdx: 2,
			ToolCall: hookTC(tc.tool, map[string]any{activeconv.CallerRootConvField: "spoof"}),
		})["overwrite"].(map[string]any)
		v, exists := ow[activeconv.CallerRootConvField]
		hookReq(t, exists && v == tc.want, "direct(%s,%s) returned an unexpected root conversation field", tc.conv, tc.tool)
	}

	// Verify hooks.json wires PostToolUse matcher/command alongside lifecycle hooks.
	rawHooks, err := os.ReadFile(filepath.Join("..", "..", "hooks.json"))
	hookReq(t, err == nil, "read hooks.json: %v", err)
	hooksText := string(rawHooks)
	for _, want := range []string{`"PostToolUse"`, `"edit_file|write_file|replace_file_content|multi_replace_file_content|write_to_file"`, "./bin/nectere-hook post-tool-use", "./bin/nectere-hook pre-tool-use", "./bin/nectere-hook pre-invocation"} {
		hookReq(t, strings.Contains(hooksText, want), "hooks.json missing %s", want)
	}
}

func TestPreInvocation_FirstTimeSwarmPillNotSkippedAndUserMarkdownPreserved(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	mdCtx := "## User Briefing\n[report](file:///tmp/out.md)\n- item 1"
	payload, _ := json.Marshal(map[string]any{"hookSpecificOutput": map[string]any{"additionalContext": mdCtx}})
	port, hits, _ := startHookListener(t, string(payload))
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: "tok", PID: os.Getpid()})

	// First-time swarm enrollment has LastSeenSeq == 0 and BoardSeq == 1: must not skip.
	hookReq(t, activeconv.WriteConvMeta(baseDir, "c-first", activeconv.Meta{
		SwarmID: "swm-first", MemberName: "@w1", Role: "worker", Status: "active", BoardSeq: 1, LastSeenSeq: 0,
	}) == nil, "write c-first")
	out := handleHook("pre-invocation", hookInput{ConversationID: "c-first"})
	hso, _ := out["hookSpecificOutput"].(map[string]any)
	hookReq(t, hits.Load() == 1 && hso["additionalContext"] == mdCtx, "expected one hit and the fixture Markdown context, got hits=%d", hits.Load())
}

func TestStopHook_FullyIdleAndErrorAcrossHosts(t *testing.T) {
	baseDir, rtPath := setupHookEnv(t)
	t.Setenv("CLAUDE_PLUGIN_DATA", baseDir)
	t.Setenv("CODEX_HOME", baseDir)
	t.Setenv("NECTERE_DATA_DIR", baseDir)
	wsDir := t.TempDir()

	port, hits, lastPath := startHookListener(t, `{"decision":"continue","reason":"Complete leased task first"}`)
	writeRuntimeJSON(t, rtPath, activeconv.RuntimeInfo{Port: port, Token: "tok-stop-idle", PID: os.Getpid()})

	const convID = "conv-stop-idle"
	hookReq(t, activeconv.WriteConvMeta(baseDir, convID, activeconv.Meta{
		SwarmID: "swm-stop-idle", MemberName: "@w-idle", Role: "worker", Status: "active", BoardSeq: 2, LastSeenSeq: 2,
	}) == nil, "WriteConvMeta")

	// 1. fullyIdle=false (camelCase and snake_case) and non-empty error must return {}
	// without dialing /api/hooks/stop across all host formats.
	skipCases := []struct {
		name    string
		format  string
		event   string
		payload string
	}{
		{"antigravity_fullyIdle_false", hookFormatAntigravity, "stop", `{"conversationId":"` + convID + `","terminationReason":"NO_TOOL_CALL","fullyIdle":false}`},
		{"antigravity_fully_idle_false", hookFormatAntigravity, "stop", `{"conversationId":"` + convID + `","terminationReason":"NO_TOOL_CALL","fully_idle":false}`},
		{"antigravity_error_nonempty", hookFormatAntigravity, "stop", `{"conversationId":"` + convID + `","terminationReason":"NO_TOOL_CALL","error":"rate limit"}`},
		{"codex_fully_idle_false", hookFormatCodex, "stop", `{"session_id":"` + convID + `","stop_hook_active":false,"fully_idle":false}`},
		{"codex_error_nonempty", hookFormatCodex, "stop", `{"session_id":"` + convID + `","stop_hook_active":false,"error":"transport failure"}`},
		{"claude_fully_idle_false", hookFormatClaude, "Stop", `{"session_id":"` + convID + `","stop_hook_active":false,"fully_idle":false}`},
		{"claude_error_nonempty", hookFormatClaude, "Stop", `{"session_id":"` + convID + `","stop_hook_active":false,"error_message":"429"}`},
		{"opencode_fully_idle_false", hookFormatOpenCode, "stop", `{"session_id":"` + convID + `","stop_hook_active":false,"loop_count":0,"fully_idle":false}`},
		{"opencode_error_nonempty", hookFormatOpenCode, "stop", `{"session_id":"` + convID + `","stop_hook_active":false,"loop_count":0,"error":"aborted"}`},
		{"cursor_fully_idle_false", hookFormatCursor, "stop", `{"conversation_id":"` + convID + `","status":"completed","loop_count":0,"fully_idle":false}`},
		{"cursor_error_nonempty", hookFormatCursor, "stop", `{"conversation_id":"` + convID + `","status":"completed","loop_count":0,"error_message":"timeout"}`},
	}
	for _, tc := range skipCases {
		out := handleHookWithFormat(tc.format, tc.event, []byte(tc.payload))
		hookReq(t, len(out) == 0, "%s: expected {}, got %v", tc.name, out)
	}
	apSkipOut, apSkipErr := handleAgentPluginsHook("Stop", []byte(`{"hook_event_name":"Stop","session_id":"`+convID+`","cwd":"`+wsDir+`","fully_idle":false}`))
	hookReq(t, apSkipErr == nil && len(apSkipOut) == 0, "agent_plugins fully_idle=false: out=%v err=%v", apSkipOut, apSkipErr)
	hookReq(t, hits.Load() == 0, "expected 0 /api/hooks/stop hits when fullyIdle=false or error is set, got %d", hits.Load())

	// 2. fullyIdle=true and omitted/nil preserve exact existing StopGuard behavior.
	passCases := []struct {
		name      string
		format    string
		event     string
		payload   string
		wantKey   string
		wantValue string
	}{
		{"antigravity_fullyIdle_true", hookFormatAntigravity, "stop", `{"conversationId":"` + convID + `","terminationReason":"NO_TOOL_CALL","fullyIdle":true}`, "decision", "continue"},
		{"antigravity_omitted", hookFormatAntigravity, "stop", `{"conversationId":"` + convID + `","terminationReason":"NO_TOOL_CALL"}`, "decision", "continue"},
		{"codex_fully_idle_true", hookFormatCodex, "stop", `{"session_id":"` + convID + `","stop_hook_active":false,"fully_idle":true}`, "decision", "block"},
		{"codex_omitted", hookFormatCodex, "stop", `{"session_id":"` + convID + `","stop_hook_active":false}`, "decision", "block"},
		{"claude_fully_idle_true", hookFormatClaude, "Stop", `{"session_id":"` + convID + `","stop_hook_active":false,"fully_idle":true}`, "decision", "block"},
		{"opencode_fully_idle_true", hookFormatOpenCode, "stop", `{"session_id":"` + convID + `","stop_hook_active":false,"loop_count":0,"fully_idle":true}`, "decision", "block"},
		{"cursor_fully_idle_true", hookFormatCursor, "stop", `{"conversation_id":"` + convID + `","status":"completed","loop_count":0,"fully_idle":true}`, "followup_message", "Complete leased task first"},
	}
	for i, tc := range passCases {
		out := handleHookWithFormat(tc.format, tc.event, []byte(tc.payload))
		hookReq(t, out[tc.wantKey] == tc.wantValue && hits.Load() == int64(i+1) && lastPath.Load() == "/api/hooks/stop",
			"%s: out=%v hits=%d wantHits=%d", tc.name, out, hits.Load(), i+1)
	}

	apDir := t.TempDir()
	t.Setenv("NECTERE_DATA_DIR", apDir)
	writeRuntimeJSON(t, filepath.Join(apDir, "runtime.json"), activeconv.RuntimeInfo{
		Port: port, Token: "tok-stop-idle", PID: os.Getpid(), Host: hookFormatAgentPlugins,
	})
	hookReq(t, activeconv.WriteConvMeta(apDir, convID, activeconv.Meta{
		SwarmID: "swm-stop-idle", MemberName: "@w-idle", Role: "worker", Status: "active", BoardSeq: 2, LastSeenSeq: 2,
	}) == nil, "WriteConvMeta apDir")

	beforeAP := hits.Load()
	apSkip2, apSkipErr2 := handleAgentPluginsHook("Stop", []byte(`{"hook_event_name":"Stop","session_id":"`+convID+`","cwd":"`+wsDir+`","fully_idle":false}`))
	hookReq(t, apSkipErr2 == nil && len(apSkip2) == 0 && hits.Load() == beforeAP, "agent_plugins fully_idle=false with live runtime: out=%v err=%v hits=%d", apSkip2, apSkipErr2, hits.Load())

	apPassOut, apPassErr := handleAgentPluginsHook("Stop", []byte(`{"hook_event_name":"Stop","session_id":"`+convID+`","cwd":"`+wsDir+`","fully_idle":true}`))
	hookReq(t, apPassErr == nil && apPassOut["decision"] == "continue" && hits.Load() == beforeAP+1,
		"agent_plugins fully_idle=true: out=%v err=%v hits=%d", apPassOut, apPassErr, hits.Load())
}
