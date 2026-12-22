package main

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
)

func startDelayedHookListener(t *testing.T, delay time.Duration, resp map[string]any) (int, *atomic.Int32, *[]map[string]any, *sync.Mutex) {
	t.Helper()
	var hits atomic.Int32
	var mu sync.Mutex
	var bodies []map[string]any
	port, _, _ := startCustomHookListener(t, func(path, _ string, req map[string]any) (int, map[string]any) {
		if path != "/api/hooks/pre-invocation" {
			return 404, map[string]any{"error": "unexpected path " + path}
		}
		hits.Add(1)
		mu.Lock()
		bodies = append(bodies, req)
		mu.Unlock()
		if delay > 0 {
			time.Sleep(delay)
		}
		return 200, resp
	})
	return port, &hits, &bodies, &mu
}

func TestFastStartHook_PreInvocation(t *testing.T) {
	t.Run("parses fields stamps timestamp and uses 600ms timeout", func(t *testing.T) {
		baseDir, runtime := setupHookEnv(t)
		_ = baseDir
		wantResp := map[string]any{
			"injectSteps": []map[string]any{
				{"systemMessage": map[string]any{"systemMessage": "", "metadata": map[string]any{"user_markdown": "> **[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux&swarm=swm-1)**"}}},
				{"systemMessage": map[string]any{"systemMessage": "<nectere_fast_start swarm_id=\"swm-1\"/>"}},
			},
		}
		// Delay 220ms (>150ms normal pre-invocation budget, well within 600ms fast-start timeout).
		port, hits, bodies, mu := startDelayedHookListener(t, 220*time.Millisecond, wantResp)
		writeRuntimeJSON(t, runtime, activeconv.RuntimeInfo{Port: port, Token: "test-tok", PID: os.Getpid()})

		artDir := t.TempDir()
		wsDir := t.TempDir()
		raw := `{"conversationId":"conv-fast-1","invocationNum":0,"workspacePaths":[` + `"` + filepath.ToSlash(wsDir) + `"` + `],"lastUserInput":"  /nectere Build parallel cache layer  ","artifactDirectoryPath":"` + filepath.ToSlash(artDir) + `"}`
		before := time.Now().UnixNano()
		out, code := handleHookWithFormatAndExit(hookFormatAuto, "pre-invocation", []byte(raw))
		after := time.Now().UnixNano()
		hookReq(t, code == 0, "expected exit code 0, got %d", code)
		hookReq(t, hits.Load() == 1, "expected 1 POST to /api/hooks/pre-invocation, got %d", hits.Load())

		steps, _ := out["injectSteps"].([]any)
		hookReq(t, len(steps) == 2, "expected 2 injectSteps within 600ms budget, got %v", out)

		mu.Lock()
		gotBody := (*bodies)[0]
		mu.Unlock()
		hookReq(t, gotBody["lastUserInput"] == "  /nectere Build parallel cache layer  ", "lastUserInput=%v", gotBody["lastUserInput"])
		hookReq(t, gotBody["artifactDirectoryPath"] == filepath.ToSlash(artDir), "artifactDirectoryPath=%v", gotBody["artifactDirectoryPath"])

		tsFloat, _ := gotBody["promptSubmitUnixNano"].(float64)
		ts := int64(tsFloat)
		hookReq(t, ts >= before && ts <= after, "promptSubmitUnixNano=%d outside [%d, %d]", ts, before, after)
	})

	t.Run("non-eligible inputs do not trigger fast-start", func(t *testing.T) {
		baseDir, runtime := setupHookEnv(t)
		// Configure 220ms delay so even an enrolled conv that hits normal 150ms path is distinguishable from fast-start.
		port, hits, bodies, mu := startDelayedHookListener(t, 220*time.Millisecond, map[string]any{"injectSteps": []map[string]any{{"systemMessage": map[string]any{"systemMessage": "late"}}}})
		writeRuntimeJSON(t, runtime, activeconv.RuntimeInfo{Port: port, Token: "test-tok", PID: os.Getpid()})

		for _, tc := range []struct {
			name string
			in   hookInput
		}{
			{
				name: "bare slash command",
				in:   hookInput{ConversationID: "conv-bare", InvocationNum: 0, LastUserInput: "/nectere"},
			},
			{
				name: "whitespace only after /nectere",
				in:   hookInput{ConversationID: "conv-space", InvocationNum: 0, LastUserInput: "  /nectere   \t  "},
			},
			{
				name: "different slash prefix",
				in:   hookInput{ConversationID: "conv-prefix", InvocationNum: 0, LastUserInput: "/nectere-help please"},
			},
			{
				name: "non-nectere prompt",
				in:   hookInput{ConversationID: "conv-plain", InvocationNum: 0, LastUserInput: "explain main.go"},
			},
			{
				name: "invocationNum greater than zero",
				in:   hookInput{ConversationID: "conv-turn2", InvocationNum: 1, LastUserInput: "/nectere Build parallel cache layer"},
			},
			{
				name: "synthetic conversation id",
				in:   hookInput{ConversationID: "exec:swm-1:w1", InvocationNum: 0, LastUserInput: "/nectere Build parallel cache layer"},
			},
		} {
			out := handleHook("pre-invocation", tc.in)
			hookReq(t, len(out) == 0, "%s: expected empty map, got %v", tc.name, out)
		}
		hookReq(t, hits.Load() == 0, "expected 0 HTTP calls for non-eligible un-enrolled inputs, got %d", hits.Load())

		// Already-enrolled caught-up conv at invocationNum==0 must still fast-path skip (no HTTP call).
		hookReq(t, activeconv.WriteConvMeta(baseDir, "conv-enrolled-caughtup", activeconv.Meta{
			SwarmID:     "swm-existing",
			BoardSeq:    4,
			LastSeenSeq: 4,
		}) == nil, "WriteConvMeta caught-up")
		outEnrolled := handleHook("pre-invocation", hookInput{
			ConversationID: "conv-enrolled-caughtup",
			InvocationNum:  0,
			LastUserInput:  "/nectere another goal",
		})
		hookReq(t, len(outEnrolled) == 0 && hits.Load() == 0, "enrolled caught-up conv must skip without fast-start: out=%v hits=%d", outEnrolled, hits.Load())

		// Already-enrolled unread conv at invocationNum==0 uses normal 150ms path (times out at 220ms) and does not stamp promptSubmitUnixNano.
		hookReq(t, activeconv.WriteConvMeta(baseDir, "conv-enrolled-unread", activeconv.Meta{
			SwarmID:   "swm-existing-2",
			AnyUnread: true,
		}) == nil, "WriteConvMeta unread")
		outUnread := handleHook("pre-invocation", hookInput{
			ConversationID: "conv-enrolled-unread",
			InvocationNum:  0,
			LastUserInput:  "/nectere another goal",
		})
		hookReq(t, len(outUnread) == 0, "enrolled conv should use 150ms timeout and time out against 220ms server: %v", outUnread)
		mu.Lock()
		defer mu.Unlock()
		hookReq(t, len(*bodies) == 1, "expected 1 normal pre-invocation attempt, got %d", len(*bodies))
		_, hasStamp := (*bodies)[0]["promptSubmitUnixNano"]
		hookReq(t, !hasStamp, "enrolled conv must not stamp promptSubmitUnixNano: %v", (*bodies)[0])
	})
}

func TestFastStartHook_SkipProfileAliasesForCanonicalHost(t *testing.T) {
	dir := t.TempDir()
	profilePath := filepath.Join(dir, "profile.json")
	writeProfile := func(alias string) {
		t.Helper()
		raw := `{"name":"fast-start-test","host_aliases":{"` + alias + `":"antigravity"}}`
		if err := os.WriteFile(profilePath, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(envModelProfileFile, profilePath)
	}

	for _, canonHost := range []string{"antigravity", "agy", "ANTIGRAVITY", "codex", "claude", "cursor", "opencode", "agent-plugins"} {
		alias := "skip-" + strings.ReplaceAll(strings.ToLower(canonHost), "_", "-")
		writeProfile(alias)
		t.Setenv("NECTERE_HOST", canonHost)
		registerProfileHostAliasesFromEnv()
		hookReq(t, normalizeHookFormat(alias) == "", "NECTERE_HOST=%q must skip reading profile.json (alias %q leaked)", canonHost, alias)
	}

	for _, nonCanonHost := range []string{"", "auto", "default", "custom-overlay-host"} {
		alias := "read-" + strings.ReplaceAll(strings.ToLower(nonCanonHost), "-", "") + "-x"
		writeProfile(alias)
		t.Setenv("NECTERE_HOST", nonCanonHost)
		registerProfileHostAliasesFromEnv()
		hookReq(t, normalizeHookFormat(alias) == hookFormatAntigravity, "NECTERE_HOST=%q must still load profile.json (alias %q missing)", nonCanonHost, alias)
	}
}
