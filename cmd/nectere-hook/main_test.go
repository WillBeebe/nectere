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

	// Clear explicit override env var to test primary short-circuiting.
	t.Setenv("NECTERE_RUNTIME_FILE", "")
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
