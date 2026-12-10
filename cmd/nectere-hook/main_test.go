package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/mcp"
)

func setupTestRuntime(t *testing.T, token string, srvURL string) string {
	t.Helper()
	dir := t.TempDir()
	port := 0
	if srvURL != "" {
		parts := strings.Split(srvURL, ":")
		port, _ = strconv.Atoi(parts[len(parts)-1])
	} else {
		port = 12345
	}
	rtBytes, _ := json.Marshal(activeconv.RuntimeInfo{Port: port, Token: token, PID: os.Getpid()})
	if err := os.WriteFile(filepath.Join(dir, "runtime.json"), rtBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PLUGIN_DATA", dir)
	t.Setenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR", dir)
	t.Setenv("NECTERE_RUNTIME_FILE", filepath.Join(dir, "runtime.json"))
	return dir
}

func TestPreToolUse_StampsDirectAndLazyMCPCalls(t *testing.T) {
	token := "tok-hook-test"
	setupTestRuntime(t, token, "")

	// 1. Non-nectere call_mcp_tool passes through untouched.
	out := handleHook("pre-tool-use", hookInput{
		ConversationID: "conv-1",
		StepIdx:        3,
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{
			Name: "call_mcp_tool",
			Args: map[string]any{"ServerName": "other", "ToolName": "foo", "Arguments": map[string]any{}},
		},
	})
	if _, hasOW := out["overwrite"]; hasOW {
		t.Fatalf("expected non-nectere tool untouched, got %+v", out)
	}

	// 2. Lazy call_mcp_tool targeting nectere stamps nested Arguments + workspace_uris on init.
	out = handleHook("pre-tool-use", hookInput{
		ConversationID: "conv-coord",
		WorkspacePaths: []string{"/tmp/repo"},
		StepIdx:        9,
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{
			Name: "call_mcp_tool",
			Args: map[string]any{
				"ServerName": "nectere",
				"ToolName":   "nex_swarm_init",
				"Arguments":  map[string]any{"goal_purpose": "Test goal"},
			},
		},
	})
	ow := out["overwrite"].(map[string]any)
	nested := ow["Arguments"].(map[string]any)
	convID, verified, err := mcp.VerifyAndStripCaller(token, "nex_swarm_init", nested)
	if err != nil || !verified || convID != "conv-coord" {
		t.Fatalf("VerifyAndStripCaller failed: conv=%q verified=%v err=%v", convID, verified, err)
	}
	if _, ok := nested["workspace_uris"]; !ok {
		t.Fatalf("expected workspace_uris auto-attached on nex_swarm_init")
	}

	// 3. Direct eager tool mcp_nectere_nex_work_report AND plugin-namespaced
	// nectere_nectere calls both stamp valid HMAC identities.
	out = handleHook("pre-tool-use", hookInput{
		ConversationID: "conv-worker-1",
		StepIdx:        12,
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{
			Name: "mcp_nectere_nectere_nex_work_report",
			Args: map[string]any{"task_name": "t1", "content": "done"},
		},
	})
	ow = out["overwrite"].(map[string]any)
	convID, verified, err = mcp.VerifyAndStripCaller(token, "nex_work_report", ow)
	if err != nil || !verified || convID != "conv-worker-1" {
		t.Fatalf("direct namespaced eager stamp failed: conv=%q verified=%v err=%v", convID, verified, err)
	}

	out = handleHook("pre-tool-use", hookInput{
		ConversationID: "conv-worker-2",
		StepIdx:        14,
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{
			Name: "call_mcp_tool",
			Args: map[string]any{
				"ServerName": "nectere_nectere",
				"ToolName":   "nex_board_post",
				"Arguments":  map[string]any{"text": "hi"},
			},
		},
	})
	ow = out["overwrite"].(map[string]any)
	nested = ow["Arguments"].(map[string]any)
	convID, verified, err = mcp.VerifyAndStripCaller(token, "nex_board_post", nested)
	if err != nil || !verified || convID != "conv-worker-2" {
		t.Fatalf("namespaced lazy call_mcp_tool stamp failed: conv=%q verified=%v err=%v", convID, verified, err)
	}
}

func TestFastPathNonSwarmAndStopLoopPrevention(t *testing.T) {
	called := false
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		_ = json.NewEncoder(w).Encode(map[string]any{"decision": "continue", "reason": "lease open"})
	}))
	defer ts.Close()

	dir := setupTestRuntime(t, "tok-fast", ts.URL)
	// Write active_convs.json containing ONLY conv-active (legacy record with BoardSeq == 0).
	idxBytes, _ := json.Marshal(map[string]activeconv.Meta{
		"conv-active": {SwarmID: "swm-1", MemberName: "coder", Role: "worker"},
	})
	if err := os.WriteFile(filepath.Join(dir, "active_convs.json"), idxBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	// Non-swarm conversation MUST NOT call HTTP server!
	out := handleHook("pre-invocation", hookInput{ConversationID: "conv-ordinary-chat"})
	if called || len(out) != 0 {
		t.Fatalf("non-swarm chat hit sidecar or returned output: called=%v out=%+v", called, out)
	}

	// Stop hook with continuationActive=true MUST NOT re-trigger!
	out = handleHook("stop", hookInput{
		ConversationID:     "conv-active",
		TerminationReason:  "NO_TOOL_CALL",
		ContinuationActive: true,
	})
	if called || len(out) != 0 {
		t.Fatalf("stop hook should not loop when continuationActive=true")
	}

	// Active swarm conversation on Stop calls sidecar and returns continue decision.
	out = handleHook("stop", hookInput{
		ConversationID:     "conv-active",
		TerminationReason:  "NO_TOOL_CALL",
		ContinuationActive: false,
	})
	if !called || out["decision"] != "continue" {
		t.Fatalf("expected active swarm Stop hook to return continue, got called=%v out=%+v", called, out)
	}
}

func TestPreInvocation_WatermarkFastPathAndLegacyFallback(t *testing.T) {
	calls := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		_ = json.NewEncoder(w).Encode(map[string]any{"systemMessage": "delta"})
	}))
	defer ts.Close()

	dir := setupTestRuntime(t, "tok-wm", ts.URL)
	idxBytes, _ := json.Marshal(map[string]activeconv.Meta{
		"conv-quiet":   {SwarmID: "s1", MemberName: "w1", Role: "worker", BoardSeq: 12, LastSeenSeq: 12, HasPendingAction: false},
		"conv-unread":  {SwarmID: "s1", MemberName: "w2", Role: "worker", BoardSeq: 15, LastSeenSeq: 12, HasPendingAction: false},
		"conv-pending": {SwarmID: "s1", MemberName: "v1", Role: "verifier", BoardSeq: 12, LastSeenSeq: 12, HasPendingAction: true},
		"conv-legacy":  {SwarmID: "s1", MemberName: "w3", Role: "worker", BoardSeq: 0, LastSeenSeq: 0},
	})
	if err := os.WriteFile(filepath.Join(dir, "active_convs.json"), idxBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Quiet conversation skips HTTP POST entirely.
	out := handleHook("pre-invocation", hookInput{ConversationID: "conv-quiet"})
	if calls != 0 || len(out) != 0 {
		t.Fatalf("expected quiet PreInvocation to skip HTTP POST, calls=%d out=%+v", calls, out)
	}

	// 2. Unread delta calls sidecar.
	out = handleHook("pre-invocation", hookInput{ConversationID: "conv-unread"})
	if calls != 1 || out["systemMessage"] != "delta" {
		t.Fatalf("expected unread PreInvocation to hit sidecar, calls=%d out=%+v", calls, out)
	}

	// 3. Caught up on seq but HasPendingAction=true calls sidecar.
	out = handleHook("pre-invocation", hookInput{ConversationID: "conv-pending"})
	if calls != 2 || out["systemMessage"] != "delta" {
		t.Fatalf("expected pending-action PreInvocation to hit sidecar, calls=%d out=%+v", calls, out)
	}

	// 4. Legacy BoardSeq == 0 falls back to HTTP POST for backward compatibility.
	out = handleHook("pre-invocation", hookInput{ConversationID: "conv-legacy"})
	if calls != 3 || out["systemMessage"] != "delta" {
		t.Fatalf("expected legacy BoardSeq==0 PreInvocation to hit sidecar, calls=%d out=%+v", calls, out)
	}
}

func TestDiscoverRuntimeShortCircuitAndRestartSafeHMAC(t *testing.T) {
	primaryDir := t.TempDir()
	secondaryDir := t.TempDir()

	// Isolate HOME so a freshly hot-reloaded live dag-runner in ~/.gemini/antigravity/plugin_data
	// does not outrank the test's synthetic primaryRT by StartedAt.
	t.Setenv("HOME", t.TempDir())
	// Clear explicit override env vars to test primary short-circuiting.
	t.Setenv("NECTERE_RUNTIME_FILE", "")
	t.Setenv("ANTIGRAVITY_DAG_RUNTIME_FILE", "")
	t.Setenv("PLUGIN_DATA", primaryDir)
	t.Setenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR", secondaryDir)

	now := time.Now().UTC()
	primaryRT, _ := json.Marshal(activeconv.RuntimeInfo{
		Port:      19001,
		Token:     "tok-primary",
		PID:       os.Getpid(), // live PID!
		StartedAt: now.Add(-10 * time.Second),
	})
	// Secondary has a newer timestamp, so if primary did NOT short-circuit on live PID, secondary would win.
	secondaryRT, _ := json.Marshal(activeconv.RuntimeInfo{
		Port:      19002,
		Token:     "tok-secondary",
		PID:       99999999,
		StartedAt: now,
	})
	if err := os.WriteFile(filepath.Join(primaryDir, "runtime.json"), primaryRT, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secondaryDir, "runtime.json"), secondaryRT, 0o600); err != nil {
		t.Fatal(err)
	}

	rt, gotPath, err := mcp.DiscoverRuntime()
	if err != nil {
		t.Fatalf("DiscoverRuntime: %v", err)
	}
	if rt.Port != 19001 || gotPath != filepath.Join(primaryDir, "runtime.json") {
		t.Fatalf("expected live primary runtime.json to beat dead secondary, got port=%d path=%q", rt.Port, gotPath)
	}

	// When two live-PID runtime.json files exist, newest StartedAt wins so a stale reused PID
	// never shadows a newer sidecar.
	newerLiveRT, _ := json.Marshal(activeconv.RuntimeInfo{
		Port:      19003,
		Token:     "tok-newer-live",
		PID:       os.Getpid(),
		StartedAt: now,
	})
	if err := os.WriteFile(filepath.Join(secondaryDir, "runtime.json"), newerLiveRT, 0o600); err != nil {
		t.Fatal(err)
	}
	rt2, gotPath2, err := mcp.DiscoverRuntime()
	if err != nil {
		t.Fatalf("DiscoverRuntime (two live): %v", err)
	}
	if rt2.Port != 19003 || gotPath2 != filepath.Join(secondaryDir, "runtime.json") {
		t.Fatalf("expected newer live runtime.json to win, got port=%d path=%q", rt2.Port, gotPath2)
	}

	// Test persisted 0600 HMAC key creation and reload stability.
	keyDir := t.TempDir()
	k1, err := mcp.LoadOrCreateHMACKey(keyDir)
	if err != nil || len(k1) < 32 {
		t.Fatalf("LoadOrCreateHMACKey first call failed: key=%q err=%v", k1, err)
	}
	k2, err := mcp.LoadOrCreateHMACKey(keyDir)
	if err != nil || k2 != k1 {
		t.Fatalf("LoadOrCreateHMACKey reload mismatch: %q vs %q err=%v", k1, k2, err)
	}
	info, err := os.Stat(filepath.Join(keyDir, "hmac.key"))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 perms on hmac.key, got %v err=%v", info.Mode().Perm(), err)
	}

	// Test rotating token fallback within 60s grace window vs after expiry vs zero expiry.
	prevTok, expiresAt := mcp.RotateRuntimeTokens(&mcp.RuntimeInfo{Token: "tok-old"}, "tok-new", now)
	if prevTok != "tok-old" || expiresAt.Sub(now) != mcp.PreviousTokenGrace {
		t.Fatalf("unexpected RotateRuntimeTokens: prev=%q grace=%v", prevTok, expiresAt.Sub(now))
	}

	sigOld := mcp.SignCaller("tok-old", "conv-7", 4, "nex_work_report")
	argsValid := map[string]any{
		mcp.CallerConvField: "conv-7",
		mcp.CallerStepField: 4,
		mcp.CallerSigField:  sigOld,
	}
	cid, ok, err := mcp.VerifyCallerWithFallback("tok-new", "tok-old", time.Now().Add(30*time.Second), "nex_work_report", argsValid)
	if err != nil || !ok || cid != "conv-7" {
		t.Fatalf("expected fallback verification within grace window to succeed, got cid=%q ok=%v err=%v", cid, ok, err)
	}

	argsZeroExp := map[string]any{
		mcp.CallerConvField: "conv-7",
		mcp.CallerStepField: 4,
		mcp.CallerSigField:  sigOld,
	}
	if _, _, err := mcp.VerifyCallerWithFallback("tok-new", "tok-old", time.Time{}, "nex_work_report", argsZeroExp); !errors.Is(err, mcp.ErrInvalidCallerSig) {
		t.Fatalf("expected ErrInvalidCallerSig when prevExpiresAt is zero (fail-closed), got %v", err)
	}

	argsExpired := map[string]any{
		mcp.CallerConvField: "conv-7",
		mcp.CallerStepField: 4,
		mcp.CallerSigField:  sigOld,
	}
	if _, _, err := mcp.VerifyCallerWithFallback("tok-new", "tok-old", time.Now().Add(-1*time.Second), "nex_work_report", argsExpired); !errors.Is(err, mcp.ErrInvalidCallerSig) {
		t.Fatalf("expected ErrInvalidCallerSig after grace expiry, got %v", err)
	}
}

func TestShardedActiveConvMeta_PreInvocationMultiSwarmAndO1(t *testing.T) {
	calls := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		_ = json.NewEncoder(w).Encode(map[string]any{"systemMessage": "parent delta"})
	}))
	defer ts.Close()

	dir := setupTestRuntime(t, "tok-shard", ts.URL)

	// Plant a corrupt sibling shard file; O(1) reads for other convIDs must ignore it.
	if err := os.MkdirAll(activeconv.ShardsDir(dir), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(activeconv.ShardPath(dir, "conv-corrupt-sibling"), []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Caught-up child swarm S1 CANNOT suppress unread RelevantBoardSeq from parent S0.
	if err := activeconv.WriteConvMeta(dir, "conv-s0-unread", activeconv.Meta{
		Swarms: []activeconv.SwarmMetaEntry{
			{
				SwarmID:          "swm-S0",
				MemberName:       "w1",
				Role:             "worker",
				Status:           "working",
				Depth:            0,
				RelevantBoardSeq: 12,
				BoardSeq:         12,
				LastSeenSeq:      9,
				HasPendingAction: false,
			},
			{
				SwarmID:          "swm-S1",
				MemberName:       "coord",
				Role:             "coordinator",
				Status:           "waiting",
				Depth:            1,
				ParentSwarmID:    "swm-S0",
				RelevantBoardSeq: 30,
				BoardSeq:         30,
				LastSeenSeq:      30,
				HasPendingAction: false,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	out := handleHook("pre-invocation", hookInput{ConversationID: "conv-s0-unread"})
	if calls != 1 || out["systemMessage"] != "parent delta" {
		t.Fatalf("expected caught-up S1 NOT to suppress unread parent S0, calls=%d out=%+v", calls, out)
	}

	// 2. Caught-up child swarm S1 CANNOT suppress HasPendingAction=true from parent S0.
	if err := activeconv.WriteConvMeta(dir, "conv-s0-pending", activeconv.Meta{
		Swarms: []activeconv.SwarmMetaEntry{
			{
				SwarmID:          "swm-S0",
				MemberName:       "w1",
				Role:             "worker",
				Status:           "working",
				Depth:            0,
				RelevantBoardSeq: 12,
				BoardSeq:         12,
				LastSeenSeq:      12,
				HasPendingAction: true,
			},
			{
				SwarmID:          "swm-S1",
				MemberName:       "coord",
				Role:             "coordinator",
				Status:           "waiting",
				Depth:            1,
				ParentSwarmID:    "swm-S0",
				RelevantBoardSeq: 30,
				BoardSeq:         30,
				LastSeenSeq:      30,
				HasPendingAction: false,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	out = handleHook("pre-invocation", hookInput{ConversationID: "conv-s0-pending"})
	if calls != 2 || out["systemMessage"] != "parent delta" {
		t.Fatalf("expected caught-up S1 NOT to suppress pending action on parent S0, calls=%d out=%+v", calls, out)
	}

	// 3. When ALL swarms are caught up (RelevantBoardSeq <= LastSeenSeq, BoardSeq > 0, no pending action),
	// loopback HTTP POST is skipped even when global BoardSeq > RelevantBoardSeq.
	if err := activeconv.WriteConvMeta(dir, "conv-all-quiet", activeconv.Meta{
		Swarms: []activeconv.SwarmMetaEntry{
			{
				SwarmID:          "swm-S0",
				MemberName:       "w1",
				Role:             "worker",
				Status:           "working",
				Depth:            0,
				RelevantBoardSeq: 12,
				BoardSeq:         99,
				LastSeenSeq:      12,
			},
			{
				SwarmID:          "swm-S1",
				MemberName:       "coord",
				Role:             "coordinator",
				Status:           "waiting",
				Depth:            1,
				ParentSwarmID:    "swm-S0",
				RelevantBoardSeq: 30,
				BoardSeq:         45,
				LastSeenSeq:      30,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	out = handleHook("pre-invocation", hookInput{ConversationID: "conv-all-quiet"})
	if calls != 2 || len(out) != 0 {
		t.Fatalf("expected quiet multi-swarm conv to skip HTTP POST, calls=%d out=%+v", calls, out)
	}

	// 4. If any swarm entry has BoardSeq == 0, fall back to HTTP POST.
	if err := activeconv.WriteConvMeta(dir, "conv-boardseq-zero", activeconv.Meta{
		Swarms: []activeconv.SwarmMetaEntry{
			{
				SwarmID:          "swm-S0",
				MemberName:       "w1",
				Role:             "worker",
				Status:           "working",
				Depth:            0,
				RelevantBoardSeq: 0,
				BoardSeq:         0,
				LastSeenSeq:      0,
			},
			{
				SwarmID:          "swm-S1",
				MemberName:       "coord",
				Role:             "coordinator",
				Status:           "waiting",
				Depth:            1,
				ParentSwarmID:    "swm-S0",
				RelevantBoardSeq: 10,
				BoardSeq:         10,
				LastSeenSeq:      10,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	out = handleHook("pre-invocation", hookInput{ConversationID: "conv-boardseq-zero"})
	if calls != 3 || out["systemMessage"] != "parent delta" {
		t.Fatalf("expected BoardSeq==0 entry to trigger HTTP fallback, calls=%d out=%+v", calls, out)
	}

	// 5. Legacy active_convs.json MUST NOT resurrect a missing/deleted shard when active_convs/ exists.
	legacyBytes, _ := json.Marshal(map[string]activeconv.Meta{
		"conv-resurrect-check": {SwarmID: "swm-legacy", MemberName: "w1", Role: "worker", BoardSeq: 1, LastSeenSeq: 0},
	})
	if err := os.WriteFile(filepath.Join(dir, "active_convs.json"), legacyBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	out = handleHook("pre-invocation", hookInput{ConversationID: "conv-resurrect-check"})
	if calls != 3 || len(out) != 0 {
		t.Fatalf("expected active_convs/ presence to block legacy fallback resurrection, calls=%d out=%+v", calls, out)
	}
}

func TestWorkspaceHooks_FastPathsPostToolUseAndPreToolUse(t *testing.T) {
	var (
		lastPath string
		lastBody hookInput
		calls    int
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		lastPath = r.URL.Path
		lastBody = hookInput{}
		_ = json.NewDecoder(r.Body).Decode(&lastBody)
		switch r.URL.Path {
		case "/api/hooks/session-start":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"injectSteps": []any{map[string]any{"systemMessage": map[string]any{"systemMessage": "ws-init"}}},
			})
		case "/api/hooks/pre-invocation":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"injectSteps": []any{map[string]any{"systemMessage": map[string]any{"systemMessage": "ws-delta"}}},
			})
		case "/api/hooks/post-tool-use":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"overwriteResult": lastBody.Result + "\n<nectere_workspace_advisory>peer owns file</nectere_workspace_advisory>",
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{})
		}
	}))
	defer ts.Close()

	token := "tok-ws-hook"
	dir := setupTestRuntime(t, token, ts.URL)
	t.Setenv("NECTERE_WORKSPACE_TRACK_SOLO", "")
	wsRoot := "/tmp/repo-ws"
	wsSibling := "/tmp/repo-ws-other"

	// 1. Idle repo with zero active_workspaces markers skips session-start, pre-invocation, and post-tool-use with 0 TCP calls.
	if out := handleHook("session-start", hookInput{ConversationID: "conv-solo", WorkspacePaths: []string{wsRoot}}); calls != 0 || len(out) != 0 {
		t.Fatalf("expected idle session-start to skip HTTP POST, calls=%d out=%+v", calls, out)
	}
	if out := handleHook("pre-invocation", hookInput{ConversationID: "conv-solo", WorkspacePaths: []string{wsRoot}}); calls != 0 || len(out) != 0 {
		t.Fatalf("expected idle pre-invocation to skip HTTP POST, calls=%d out=%+v", calls, out)
	}
	if out := handleHook("post-tool-use", hookInput{
		ConversationID: "conv-solo",
		WorkspacePaths: []string{wsRoot},
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{Name: "edit_file", Args: map[string]any{"Path": wsRoot + "/a.go"}},
		Result: "ok",
	}); calls != 0 || len(out) != 0 {
		t.Fatalf("expected idle post-tool-use to skip HTTP POST, calls=%d out=%+v", calls, out)
	}

	// 2. Write active workspace marker (Version=1, BusSeq=1): session-start and pre-invocation now dial sidecar.
	if err := activeconv.WriteWorkspaceMarker(dir, "file://"+wsRoot+"/", activeconv.WorkspaceMarker{
		WSKey:        wsRoot,
		Version:      1,
		BusSeq:       1,
		ActiveSwarms: 1,
		UpdatedAt:    time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	out := handleHook("session-start", hookInput{
		ConversationID:     "conv-solo",
		RootConversationID: "conv-root-1",
		WorkspacePaths:     []string{"file://" + wsRoot + "/"},
	})
	if calls != 1 || lastPath != "/api/hooks/session-start" || len(out["injectSteps"].([]any)) != 1 {
		t.Fatalf("expected session-start to dial sidecar when workspace marker active, calls=%d path=%s out=%+v", calls, lastPath, out)
	}

	out = handleHook("pre-invocation", hookInput{
		ConversationID:     "conv-solo",
		RootConversationID: "conv-root-1",
		WorkspacePaths:     []string{wsRoot},
		InvocationNum:      0,
	})
	if calls != 2 || lastPath != "/api/hooks/pre-invocation" || len(out["injectSteps"].([]any)) != 1 {
		t.Fatalf("expected pre-invocation to dial sidecar when seen missing, calls=%d path=%s out=%+v", calls, lastPath, out)
	}

	// 3. Once seen catches up (Version=1, BusSeq=1), pre-invocation skips even with invocationNum > 0.
	if err := activeconv.WriteWorkspaceSeen(dir, "conv-solo", activeconv.WorkspaceSeen{
		Versions:  map[string]uint64{wsRoot: 1},
		BusSeqs:   map[string]uint64{wsRoot: 1},
		UpdatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if out = handleHook("pre-invocation", hookInput{
		ConversationID: "conv-solo",
		WorkspacePaths: []string{wsRoot},
		InvocationNum:  2,
	}); calls != 2 || len(out) != 0 {
		t.Fatalf("expected caught-up pre-invocation to skip HTTP POST, calls=%d out=%+v", calls, out)
	}

	// 4. Bumping Version or BusSeq re-triggers pre-invocation.
	if err := activeconv.WriteWorkspaceMarker(dir, wsRoot, activeconv.WorkspaceMarker{
		WSKey:        wsRoot,
		Version:      1,
		BusSeq:       2,
		ActiveSwarms: 1,
		UpdatedAt:    time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	out = handleHook("pre-invocation", hookInput{
		ConversationID: "conv-solo",
		WorkspacePaths: []string{wsRoot},
		InvocationNum:  3,
	})
	if calls != 3 || lastBody.InvocationNum != 3 || lastBody.RootConversationID != "" {
		t.Fatalf("expected bumped BusSeq to trigger pre-invocation with InvocationNum=3, calls=%d body=%+v", calls, lastBody)
	}

	// 5. post-tool-use skips non-empty Error, out-of-workspace paths (brain & sibling prefix), and passes Path / TargetFile.
	if out = handleHook("post-tool-use", hookInput{
		ConversationID: "conv-solo",
		WorkspacePaths: []string{wsRoot},
		Error:          "permission denied",
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{Name: "edit_file", Args: map[string]any{"Path": wsRoot + "/a.go"}},
	}); calls != 3 || len(out) != 0 {
		t.Fatalf("expected post-tool-use to skip on error, calls=%d out=%+v", calls, out)
	}
	for _, outside := range []string{"/home/user/.gemini/antigravity/brain/notes.md", wsSibling + "/a.go"} {
		if out = handleHook("post-tool-use", hookInput{
			ConversationID: "conv-solo",
			WorkspacePaths: []string{wsRoot},
			ToolCall: &struct {
				ID   string         `json:"id"`
				Name string         `json:"name"`
				Args map[string]any `json:"args"`
			}{Name: "edit_file", Args: map[string]any{"Path": outside}},
			Result: "ok",
		}); calls != 3 || len(out) != 0 {
			t.Fatalf("expected post-tool-use to skip outside path %q, calls=%d out=%+v", outside, calls, out)
		}
	}

	// Path field succeeds and returns overwriteResult.
	out = handleHook("post-tool-use", hookInput{
		ConversationID:     "conv-solo",
		RootConversationID: "conv-root-1",
		WorkspacePaths:     []string{wsRoot},
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{Name: "edit_file", Args: map[string]any{"Path": wsRoot + "/pkg/a.go"}},
		Result: "Edited pkg/a.go",
	})
	if calls != 4 || lastPath != "/api/hooks/post-tool-use" || !strings.Contains(out["overwriteResult"].(string), "<nectere_workspace_advisory>") {
		t.Fatalf("expected post-tool-use Path advisory passthrough, calls=%d path=%s out=%+v", calls, lastPath, out)
	}

	// Legacy TargetFile field also succeeds.
	out = handleHook("post-tool-use", hookInput{
		ConversationID: "conv-solo",
		WorkspacePaths: []string{wsRoot},
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{Name: "replace_file_content", Args: map[string]any{"TargetFile": wsRoot + "/pkg/b.go"}},
		Result: "Replaced pkg/b.go",
	})
	if calls != 5 || !strings.Contains(out["overwriteResult"].(string), "Replaced pkg/b.go") {
		t.Fatalf("expected post-tool-use TargetFile advisory passthrough, calls=%d out=%+v", calls, out)
	}

	// NECTERE_WORKSPACE_TRACK_SOLO=1 triggers post-tool-use even without an existing workspace marker.
	if err := activeconv.RemoveWorkspaceMarker(dir, wsRoot); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NECTERE_WORKSPACE_TRACK_SOLO", "1")
	out = handleHook("post-tool-use", hookInput{
		ConversationID: "conv-solo",
		WorkspacePaths: []string{wsRoot},
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{Name: "write_file", Args: map[string]any{"Path": wsRoot + "/pkg/c.go"}},
		Result: "Wrote pkg/c.go",
	})
	if calls != 6 || !strings.Contains(out["overwriteResult"].(string), "Wrote pkg/c.go") {
		t.Fatalf("expected NECTERE_WORKSPACE_TRACK_SOLO=1 to allow post-tool-use without marker, calls=%d out=%+v", calls, out)
	}

	// 6. pre-tool-use attaches workspace_uris + _caller_root_conv_id for nex_workspace (lazy & direct),
	// and strips spoofed _caller_root_conv_id when RootConversationID is empty.
	out = handleHook("pre-tool-use", hookInput{
		ConversationID:     "conv-sub-1",
		RootConversationID: "conv-root-1",
		WorkspacePaths:     []string{wsRoot},
		StepIdx:            5,
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{
			Name: "call_mcp_tool",
			Args: map[string]any{
				"ServerName": "nectere_nectere",
				"ToolName":   "nex_workspace",
				"Arguments":  map[string]any{"action": "status", activeconv.CallerRootConvField: "spoofed"},
			},
		},
	})
	ow := out["overwrite"].(map[string]any)
	nested := ow["Arguments"].(map[string]any)
	if nested[activeconv.CallerRootConvField] != "conv-root-1" {
		t.Fatalf("expected %s=conv-root-1, got %v", activeconv.CallerRootConvField, nested[activeconv.CallerRootConvField])
	}
	if wsURIs, ok := nested["workspace_uris"].([]string); !ok || len(wsURIs) != 1 || wsURIs[0] != "file://"+wsRoot {
		t.Fatalf("expected workspace_uris attached on lazy nex_workspace, got %#v", nested["workspace_uris"])
	}

	// Empty RootConversationID strips any LLM-supplied _caller_root_conv_id.
	out = handleHook("pre-tool-use", hookInput{
		ConversationID: "conv-sub-1",
		WorkspacePaths: []string{wsRoot},
		StepIdx:        6,
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{
			Name: "call_mcp_tool",
			Args: map[string]any{
				"ServerName": "nectere",
				"ToolName":   "nex_workspace",
				"Arguments":  map[string]any{"action": "status", activeconv.CallerRootConvField: "spoofed"},
			},
		},
	})
	nested = out["overwrite"].(map[string]any)["Arguments"].(map[string]any)
	if _, exists := nested[activeconv.CallerRootConvField]; exists {
		t.Fatalf("expected spoofed %s stripped when RootConversationID empty", activeconv.CallerRootConvField)
	}

	// Direct eager nex_workspace attaches workspace_uris + _caller_root_conv_id.
	out = handleHook("pre-tool-use", hookInput{
		ConversationID:     "conv-sub-1",
		RootConversationID: "conv-root-1",
		WorkspacePaths:     []string{wsRoot},
		StepIdx:            7,
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{
			Name: "nex_workspace",
			Args: map[string]any{"action": "status"},
		},
	})
	ow = out["overwrite"].(map[string]any)
	if ow[activeconv.CallerRootConvField] != "conv-root-1" {
		t.Fatalf("expected direct nex_workspace %s=conv-root-1, got %v", activeconv.CallerRootConvField, ow[activeconv.CallerRootConvField])
	}
	if wsURIs, ok := ow["workspace_uris"].([]string); !ok || len(wsURIs) != 1 || wsURIs[0] != "file://"+wsRoot {
		t.Fatalf("expected workspace_uris attached on direct nex_workspace, got %#v", ow["workspace_uris"])
	}

	// Direct eager nex_workspace with spoofed _caller_root_conv_id and empty RootConversationID
	// explicitly overwrites _caller_root_conv_id with "" (shallow merge cannot rely on key omission).
	out = handleHook("pre-tool-use", hookInput{
		ConversationID: "conv-sub-1",
		WorkspacePaths: []string{wsRoot},
		StepIdx:        8,
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{
			Name: "mcp_nectere_nectere_nex_workspace",
			Args: map[string]any{"action": "claim", activeconv.CallerRootConvField: "victim-root"},
		},
	})
	ow = out["overwrite"].(map[string]any)
	if v, exists := ow[activeconv.CallerRootConvField]; !exists || v != "" {
		t.Fatalf("expected direct nex_workspace spoofed %s overwritten with empty string, got exists=%v val=%#v", activeconv.CallerRootConvField, exists, v)
	}

	// Direct eager non-workspace Nectere tool also clears spoofed _caller_root_conv_id even when RootConversationID is set.
	out = handleHook("pre-tool-use", hookInput{
		ConversationID:     "conv-sub-1",
		RootConversationID: "conv-root-1",
		StepIdx:            9,
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{
			Name: "nex_board_post",
			Args: map[string]any{"text": "hi", activeconv.CallerRootConvField: "victim-root"},
		},
	})
	ow = out["overwrite"].(map[string]any)
	if v, exists := ow[activeconv.CallerRootConvField]; !exists || v != "" {
		t.Fatalf("expected direct non-workspace spoofed %s overwritten with empty string, got exists=%v val=%#v", activeconv.CallerRootConvField, exists, v)
	}

	// Unsigned early-exit paths (empty ConversationID) still neutralize spoofed _caller_root_conv_id for both lazy and direct calls.
	out = handleHook("pre-tool-use", hookInput{
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{
			Name: "nex_workspace",
			Args: map[string]any{"action": "status", activeconv.CallerRootConvField: "victim-root"},
		},
	})
	ow = out["overwrite"].(map[string]any)
	if v, exists := ow[activeconv.CallerRootConvField]; !exists || v != "" {
		t.Fatalf("expected unsigned direct spoofed %s cleared, got exists=%v val=%#v", activeconv.CallerRootConvField, exists, v)
	}

	out = handleHook("pre-tool-use", hookInput{
		ToolCall: &struct {
			ID   string         `json:"id"`
			Name string         `json:"name"`
			Args map[string]any `json:"args"`
		}{
			Name: "call_mcp_tool",
			Args: map[string]any{
				"ServerName": "nectere",
				"ToolName":   "nex_workspace",
				"Arguments":  map[string]any{"action": "status", activeconv.CallerRootConvField: "victim-root"},
			},
		},
	})
	nested = out["overwrite"].(map[string]any)["Arguments"].(map[string]any)
	if _, exists := nested[activeconv.CallerRootConvField]; exists {
		t.Fatalf("expected unsigned lazy spoofed %s stripped, got %#v", activeconv.CallerRootConvField, nested)
	}

	// 7. Verify hooks.json includes PostToolUse matching edit tools.
	rawHooks, err := os.ReadFile(filepath.Join("..", "..", "hooks.json"))
	if err != nil {
		t.Fatalf("read hooks.json: %v", err)
	}
	var hooksCfg map[string]map[string][]struct {
		Matcher string `json:"matcher"`
		Hooks   []struct {
			Command string `json:"command"`
			Timeout int    `json:"timeout"`
		} `json:"hooks"`
	}
	if err := json.Unmarshal(rawHooks, &hooksCfg); err != nil {
		t.Fatalf("parse hooks.json: %v", err)
	}
	postHooks := hooksCfg["nectere-swarm"]["PostToolUse"]
	if len(postHooks) != 1 || postHooks[0].Matcher != "edit_file|write_file|replace_file_content|multi_replace_file_content|write_to_file" {
		t.Fatalf("unexpected PostToolUse config in hooks.json: %+v", postHooks)
	}
	if len(postHooks[0].Hooks) != 1 || postHooks[0].Hooks[0].Command != "./bin/nectere-hook post-tool-use" {
		t.Fatalf("unexpected PostToolUse command in hooks.json: %+v", postHooks[0].Hooks)
	}
}

func TestPreInvocation_FirstTimeSwarmPillNotSkippedAndUserMarkdownPreserved(t *testing.T) {
	calls := 0
	const pillMarkdown = `> **[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux)** · Swarm ` + "`Demo`" + ` (` + "`swm-demo`" + `)`
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		_ = json.NewEncoder(w).Encode(map[string]any{
			"injectSteps": []any{
				map[string]any{
					"systemMessage": map[string]any{
						"systemMessage": "",
						"metadata": map[string]any{
							"user_markdown": pillMarkdown,
						},
					},
				},
			},
		})
	}))
	defer ts.Close()

	dir := setupTestRuntime(t, "tok-ui-pill", ts.URL)

	// 1. Newly anchored coordinator (BoardSeq=1, RelevantBoardSeq=0, LastSeenSeq=0)
	// must NOT skip PreInvocation so its one-time Swarm Board Pill can emit.
	if err := activeconv.WriteConvMeta(dir, "conv-coord-fresh", activeconv.Meta{
		Swarms: []activeconv.SwarmMetaEntry{
			{
				SwarmID:          "swm-demo",
				MemberName:       "coordinator",
				Role:             "coordinator",
				Status:           "working",
				Depth:            0,
				RelevantBoardSeq: 0,
				BoardSeq:         1,
				LastSeenSeq:      0,
				HasPendingAction: false,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}

	out := handleHook("pre-invocation", hookInput{ConversationID: "conv-coord-fresh", InvocationNum: 0})
	if calls != 1 {
		t.Fatalf("expected fresh swarm shard (LastSeenSeq=0) to hit sidecar, got calls=%d out=%+v", calls, out)
	}
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("marshal hook output: %v", err)
	}
	if !strings.Contains(string(raw), `"systemMessage":""`) || !strings.Contains(string(raw), `"user_markdown"`) {
		t.Fatalf("expected empty systemMessage and metadata.user_markdown preserved, got: %s", string(raw))
	}
	var parsed struct {
		InjectSteps []struct {
			SystemMessage struct {
				SystemMessage string            `json:"systemMessage"`
				Metadata      map[string]string `json:"metadata"`
			} `json:"systemMessage"`
		} `json:"injectSteps"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil || len(parsed.InjectSteps) != 1 {
		t.Fatalf("unexpected injectSteps JSON %s (err=%v)", string(raw), err)
	}
	if parsed.InjectSteps[0].SystemMessage.SystemMessage != "" || parsed.InjectSteps[0].SystemMessage.Metadata["user_markdown"] != pillMarkdown {
		t.Fatalf("unexpected decoded user_markdown payload: %+v", parsed.InjectSteps[0])
	}

	// 2. Multi-swarm member with caught-up parent S0 (LastSeenSeq=12) and newly joined
	// child S1 (BoardSeq=1, RelevantBoardSeq=0, LastSeenSeq=0) must NOT skip.
	if err := activeconv.WriteConvMeta(dir, "conv-multi-fresh-child", activeconv.Meta{
		Swarms: []activeconv.SwarmMetaEntry{
			{
				SwarmID:          "swm-S0",
				MemberName:       "w1",
				Role:             "worker",
				Status:           "working",
				Depth:            0,
				RelevantBoardSeq: 12,
				BoardSeq:         12,
				LastSeenSeq:      12,
			},
			{
				SwarmID:          "swm-S1",
				MemberName:       "coordinator",
				Role:             "coordinator",
				Status:           "working",
				Depth:            1,
				ParentSwarmID:    "swm-S0",
				RelevantBoardSeq: 0,
				BoardSeq:         1,
				LastSeenSeq:      0,
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	out = handleHook("pre-invocation", hookInput{ConversationID: "conv-multi-fresh-child", InvocationNum: 3})
	if calls != 2 || len(out) == 0 {
		t.Fatalf("expected newly joined child swarm (LastSeenSeq=0) to hit sidecar, calls=%d out=%+v", calls, out)
	}

	// 3. Non-swarm conversation still exits in O(1) with 0 sidecar calls.
	out = handleHook("pre-invocation", hookInput{ConversationID: "conv-solo-fastpath", InvocationNum: 0})
	if calls != 2 || len(out) != 0 {
		t.Fatalf("expected non-swarm conversation to skip HTTP POST, calls=%d out=%+v", calls, out)
	}
}
