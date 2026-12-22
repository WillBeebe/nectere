package server

import (
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
)

func TestFastStart_Turn0PreInvocation(t *testing.T) {
	t.Setenv("NECTERE_MODEL_PROFILE_FILE", "")
	h := newServerTestHarness(t, true)
	ts := mustLiveServer(t, h.Handler)

	sub, ok := h.Srv.events.subscribe()
	if !ok {
		t.Fatal("events.subscribe failed")
	}
	defer h.Srv.events.unsubscribe(sub)

	artDir := t.TempDir()
	wsDir := t.TempDir()
	beforeTele := telemetry.Default().GraphLaunch.Snapshot()
	promptUnix := time.Now().Add(-15 * time.Millisecond).UnixNano()

	body := map[string]any{
		"conversationId":        "conv-fast-start-1",
		"rootConversationId":    "conv-fast-start-1",
		"workspacePaths":        []string{wsDir},
		"invocationNum":         0,
		"host":                  "antigravity",
		"lastUserInput":         "  /nectere Build parallel cache layer and benchmark hit rate  ",
		"artifactDirectoryPath": artDir,
		"promptSubmitUnixNano":  promptUnix,
	}
	code, _, raw := h.doLive(t, ts.URL, http.MethodPost, "/api/hooks/pre-invocation", body)
	parsed := mustDecodePreInv(t, code, raw, 2)

	// (1) Verify immediate SSE broadcast ("swarm_init" with Immediate=true on urgent channel).
	select {
	case <-sub.urgent:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for urgent SSE wakeup on swarm_init")
	}
	evs := h.Srv.events.drain(sub)
	if len(evs) == 0 {
		t.Fatal("expected drained SSE events after urgent wakeup")
	}
	var gotInitSSE *sseEvent
	for i := range evs {
		if evs[i].Event == "swarm" && evs[i].Action == "swarm_init" {
			gotInitSSE = &evs[i]
			break
		}
	}
	if gotInitSSE == nil || !gotInitSSE.Immediate {
		t.Fatalf("expected Immediate=true swarm_init SSE event, got %+v", evs)
	}

	// (2) Verify conversation is enrolled as @coordinator with Cogitamus signed plan & FastStart config.
	mems := h.Swarms.MembershipsForConversation("conv-fast-start-1")
	if len(mems) != 1 || mems[0].Role != swarm.RoleCoordinator {
		t.Fatalf("unexpected memberships after fast-start: %+v", mems)
	}
	snap, found := h.Swarms.GetSwarm(mems[0].SwarmID)
	if !found || snap == nil {
		t.Fatalf("GetSwarm(%s) not found", mems[0].SwarmID)
	}
	if snap.SwarmID != gotInitSSE.Target {
		t.Fatalf("SSE target=%q != created SwarmID=%q", gotInitSSE.Target, snap.SwarmID)
	}
	if snap.Planner != swarm.PlannerCogitamus || !snap.AutoSettle || !snap.GuidedReview ||
		snap.DefaultWitnessStrategy != "cross_family" || snap.DefaultWitnessCount != 2 || snap.AnnealingMode != "balanced" {
		t.Fatalf("unexpected swarm config: planner=%q auto_settle=%v guided=%v strategy=%q witnesses=%d annealing=%q",
			snap.Planner, snap.AutoSettle, snap.GuidedReview, snap.DefaultWitnessStrategy, snap.DefaultWitnessCount, snap.AnnealingMode)
	}
	wantWS := "file://" + wsDir
	if len(snap.WorkspaceURIs) != 1 || snap.WorkspaceURIs[0] != wantWS {
		t.Fatalf("WorkspaceURIs = %v, want [%q]", snap.WorkspaceURIs, wantWS)
	}
	if len(snap.Tasks) < 2 || snap.NexumPlanHead == "" || snap.NexumPlanHead == snap.NexumGoalID {
		t.Fatalf("expected signed Cogitamus plan, got tasks=%d plan_head=%q goal=%q", len(snap.Tasks), snap.NexumPlanHead, snap.NexumGoalID)
	}

	// (3) Step 0: user_markdown zero-token card with sidecar:// pill + <agent-embed src="file:///..."> pointing to written SVG HTML.
	userStep := parsed.InjectSteps[0].SystemMessage
	if userStep == nil || userStep.SystemMessage != "" {
		t.Fatalf("user_markdown step must use 0 model tokens (systemMessage == \"\"): %+v", userStep)
	}
	userMD := userStep.Metadata["user_markdown"]
	wantPillURL := "sidecar://nectere/dag_runner/?view=aux&swarm=" + snap.SwarmID
	if !strings.Contains(userMD, wantPillURL) {
		t.Fatalf("user_markdown missing sidecar pill %q: %q", wantPillURL, userMD)
	}
	htmlPath := filepath.Join(artDir, "nectere-first-graph-"+snap.SwarmID+".html")
	wantFileURI := (&url.URL{Scheme: "file", Path: filepath.ToSlash(htmlPath)}).String()
	wantEmbed := `<agent-embed src="` + wantFileURI + `"></agent-embed>`
	if !strings.Contains(userMD, wantEmbed) {
		t.Fatalf("user_markdown missing embed %q: %q", wantEmbed, userMD)
	}
	htmlBytes, err := os.ReadFile(htmlPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", htmlPath, err)
	}
	htmlStr := string(htmlBytes)
	if !strings.Contains(htmlStr, "<svg ") || !strings.Contains(htmlStr, snap.SwarmID) || strings.Contains(htmlStr, "<script") {
		t.Fatalf("unexpected SVG HTML artifact: %s", htmlStr)
	}

	// (4) Step 1: model-facing <nectere_fast_start> system message with swarm_id, plan_head, tasks, ready_tasks, and skip-init instruction.
	modelStep := parsed.InjectSteps[1].SystemMessage
	if modelStep == nil || modelStep.SystemMessage == "" {
		t.Fatalf("expected non-empty model-facing systemMessage: %+v", modelStep)
	}
	msg := modelStep.SystemMessage
	for _, want := range []string{
		"<nectere_fast_start ",
		"</nectere_fast_start>",
		snap.SwarmID,
		snap.NexumPlanHead,
		"ready_tasks:",
		"signed_tasks:",
		"nex_swarm_init",
		"SKILL.md",
		"nex_swarm_init.json",
	} {
		if !strings.Contains(msg, want) {
			t.Fatalf("<nectere_fast_start> missing %q:\n%s", want, msg)
		}
	}
	ready, err := h.Swarms.ReadyTasks(snap.SwarmID)
	if err != nil || len(ready) == 0 {
		t.Fatalf("ReadyTasks(%s): ready=%v err=%v", snap.SwarmID, ready, err)
	}
	for _, rName := range ready {
		if !strings.Contains(msg, rName) {
			t.Fatalf("<nectere_fast_start> missing ready task %q:\n%s", rName, msg)
		}
	}
	for name, task := range snap.Tasks {
		if !strings.Contains(msg, name) || !strings.Contains(msg, strings.TrimSpace(task.Purpose)) {
			t.Fatalf("<nectere_fast_start> missing task %q purpose %q:\n%s", name, task.Purpose, msg)
		}
	}

	// (5) Layer 5 telemetry recorded PromptToInit and FastStartHits.
	afterTele := telemetry.Default().GraphLaunch.Snapshot()
	if afterTele.FastStartHits <= beforeTele.FastStartHits || afterTele.PromptToInit.Count <= beforeTele.PromptToInit.Count {
		t.Fatalf("expected GraphLaunch FastStartHits & PromptToInit increment: before=%+v after=%+v", beforeTele, afterTele)
	}

	// (6) Subsequent Turn 1 PreInvocation should not re-run fast-start and should not re-emit duplicate swarm pill.
	code2, _, raw2 := h.doLive(t, ts.URL, http.MethodPost, "/api/hooks/pre-invocation", map[string]any{
		"conversationId": "conv-fast-start-1",
		"invocationNum":  1,
		"lastUserInput":  "/nectere ignored on turn 1",
	})
	if code2 != http.StatusOK {
		t.Fatalf("turn 1 code=%d body=%s", code2, raw2)
	}
	if len(h.Swarms.MembershipsForConversation("conv-fast-start-1")) != 1 {
		t.Fatalf("turn 1 created duplicate swarm")
	}
	if strings.Contains(string(raw2), "Open Nectere Board") {
		t.Fatalf("turn 1 re-emitted duplicate swarm pill: %s", raw2)
	}
}

func TestFastStart_SkipsNonEligibleCases(t *testing.T) {
	t.Setenv("NECTERE_MODEL_PROFILE_FILE", "")
	h := newServerTestHarness(t, true)
	ts := mustLiveServer(t, h.Handler)

	// Enroll one existing conversation so already-enrolled guard can be verified directly.
	existing, err := h.Swarms.InitSwarm(t.Context(), swarm.InitSwarmRequest{
		GoalPurpose:       "Existing active swarm",
		Title:             "Existing",
		Planner:           swarm.PlannerCogitamus,
		CoordinatorConvID: "conv-already-enrolled",
	})
	if err != nil {
		t.Fatalf("InitSwarm existing: %v", err)
	}

	for _, tc := range []struct {
		name string
		body map[string]any
	}{
		{
			name: "bare /nectere",
			body: map[string]any{"conversationId": "conv-bare", "invocationNum": 0, "lastUserInput": "/nectere"},
		},
		{
			name: "/nectere with whitespace only",
			body: map[string]any{"conversationId": "conv-ws", "invocationNum": 0, "lastUserInput": "  /nectere   \t "},
		},
		{
			name: "non-/nectere prompt",
			body: map[string]any{"conversationId": "conv-plain", "invocationNum": 0, "lastUserInput": "review this PR"},
		},
		{
			name: "/nectere-prefixed non-command",
			body: map[string]any{"conversationId": "conv-dash", "invocationNum": 0, "lastUserInput": "/nectere-hook run"},
		},
		{
			name: "invocationNum > 0",
			body: map[string]any{"conversationId": "conv-inv2", "invocationNum": 2, "lastUserInput": "/nectere build index"},
		},
		{
			name: "contextOnly=true",
			body: map[string]any{"conversationId": "conv-ctx", "invocationNum": 0, "contextOnly": true, "lastUserInput": "/nectere build index"},
		},
		{
			name: "synthetic convId",
			body: map[string]any{"conversationId": "exec:swm-1:w1", "invocationNum": 0, "lastUserInput": "/nectere build index"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, _, raw := h.doLive(t, ts.URL, http.MethodPost, "/api/hooks/pre-invocation", tc.body)
			if code != http.StatusOK || strings.Contains(string(raw), "<nectere_fast_start") {
				t.Fatalf("%s unexpectedly triggered fast-start: code=%d body=%s", tc.name, code, raw)
			}
			cid, _ := tc.body["conversationId"].(string)
			if mems := h.Swarms.MembershipsForConversation(cid); len(mems) != 0 {
				t.Fatalf("%s created swarm memberships: %+v", tc.name, mems)
			}
		})
	}

	t.Run("already-enrolled conv with invocationNum==0", func(t *testing.T) {
		code, _, raw := h.doLive(t, ts.URL, http.MethodPost, "/api/hooks/pre-invocation", map[string]any{
			"conversationId": "conv-already-enrolled",
			"invocationNum":  0,
			"lastUserInput":  "/nectere try to re-init",
		})
		if code != http.StatusOK || strings.Contains(string(raw), "<nectere_fast_start") {
			t.Fatalf("already-enrolled conv triggered fast-start: code=%d body=%s", code, raw)
		}
		if mems := h.Swarms.MembershipsForConversation("conv-already-enrolled"); len(mems) != 1 || mems[0].SwarmID != existing.SwarmID {
			t.Fatalf("memberships mutated unexpectedly: %+v", mems)
		}
	})
}

func TestFastStart_ArtifactDirectorySafety(t *testing.T) {
	t.Setenv("NECTERE_MODEL_PROFILE_FILE", "")
	h := newServerTestHarness(t, true)
	ts := mustLiveServer(t, h.Handler)

	nonExistent := filepath.Join(t.TempDir(), "does-not-exist")
	traversalDir := t.TempDir() + "/../escape"
	targetRealDir := t.TempDir()
	symlinkDir := filepath.Join(t.TempDir(), "sym-art")
	if err := os.Symlink(targetRealDir, symlinkDir); err != nil {
		t.Fatalf("Symlink: %v", err)
	}
	fileNotDir := filepath.Join(t.TempDir(), "plain.txt")
	if err := os.WriteFile(fileNotDir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		conv string
		dir  string
	}{
		{name: "empty artifact dir", conv: "conv-art-empty", dir: ""},
		{name: "relative artifact dir", conv: "conv-art-rel", dir: "relative/artifacts"},
		{name: "traversal artifact dir", conv: "conv-art-dotdot", dir: traversalDir},
		{name: "non-existent artifact dir", conv: "conv-art-missing", dir: nonExistent},
		{name: "symlink artifact dir", conv: "conv-art-sym", dir: symlinkDir},
		{name: "regular file artifact path", conv: "conv-art-file", dir: fileNotDir},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, _, raw := h.doLive(t, ts.URL, http.MethodPost, "/api/hooks/pre-invocation", map[string]any{
				"conversationId":        tc.conv,
				"invocationNum":         0,
				"lastUserInput":         "/nectere Verify safe artifact handling",
				"artifactDirectoryPath": tc.dir,
			})
			parsed := mustDecodePreInv(t, code, raw, 2)
			var check json.RawMessage = raw
			_ = check
			md := parsed.InjectSteps[0].SystemMessage.Metadata["user_markdown"]
			if !strings.Contains(md, "Open Nectere Board") {
				t.Fatalf("missing pill fallback in user_markdown: %q", md)
			}
			if strings.Contains(md, "<agent-embed") {
				t.Fatalf("unsafe/unwritable dir must omit <agent-embed>, got %q", md)
			}
			if entries, err := os.ReadDir(targetRealDir); err == nil && len(entries) != 0 {
				t.Fatalf("symlink artifact dir wrote through to target: %+v", entries)
			}
		})
	}
	if os.Geteuid() != 0 {
		roDir := t.TempDir()
		if err := os.Chmod(roDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(roDir, 0o700) })
		t.Run("unwritable artifact dir", func(t *testing.T) {
			code, _, raw := h.doLive(t, ts.URL, http.MethodPost, "/api/hooks/pre-invocation", map[string]any{
				"conversationId":        "conv-art-ro",
				"invocationNum":         0,
				"lastUserInput":         "/nectere Verify unwritable fallback",
				"artifactDirectoryPath": roDir,
			})
			parsed := mustDecodePreInv(t, code, raw, 2)
			md := parsed.InjectSteps[0].SystemMessage.Metadata["user_markdown"]
			if !strings.Contains(md, "Open Nectere Board") || strings.Contains(md, "<agent-embed") {
				t.Fatalf("expected pill without embed on unwritable dir, got %q", md)
			}
		})
	}
}

func TestFastStart_PromptSubmitSanityClamp(t *testing.T) {
	now := time.Unix(1_760_000_000, 500_000_000)

	if got := clampFastStartPromptSubmit(0, now); !got.IsZero() {
		t.Fatalf("zero unixNano: got %v, want zero", got)
	}
	if got := clampFastStartPromptSubmit(-1000, now); !got.IsZero() {
		t.Fatalf("negative unixNano: got %v, want zero", got)
	}
	if got := clampFastStartPromptSubmit(1_760_000_000, now); !got.IsZero() {
		t.Fatalf("seconds-instead-of-nanos: got %v, want zero", got)
	}
	if got := clampFastStartPromptSubmit(now.Add(-fastStartMaxPromptAge-time.Second).UnixNano(), now); !got.IsZero() {
		t.Fatalf("stale >maxAge: got %v, want zero", got)
	}
	if got := clampFastStartPromptSubmit(now.Add(fastStartMaxFutureSkew+time.Second).UnixNano(), now); !got.IsZero() {
		t.Fatalf("far-future >maxFutureSkew: got %v, want zero", got)
	}

	valid := now.Add(-25 * time.Millisecond)
	if got := clampFastStartPromptSubmit(valid.UnixNano(), now); !got.Equal(valid) {
		t.Fatalf("valid timestamp: got %v, want %v", got, valid)
	}
	slightFuture := now.Add(500 * time.Millisecond)
	if got := clampFastStartPromptSubmit(slightFuture.UnixNano(), now); !got.Equal(now) {
		t.Fatalf("slight future skew should clamp to now: got %v, want %v", got, now)
	}

	// End-to-end HTTP verification: bogus timestamps still complete fast-start
	// without polluting prompt_to_init, prompt_to_first_ack, or fast_start_hits.
	t.Setenv("NECTERE_MODEL_PROFILE_FILE", "")
	h := newServerTestHarness(t, true)
	ts := mustLiveServer(t, h.Handler)

	for _, tc := range []struct {
		name string
		conv string
		nano int64
	}{
		{name: "ancient_seconds", conv: "conv-clamp-ancient", nano: 1_700_000_000},
		{name: "far_future", conv: "conv-clamp-future", nano: time.Now().Add(10 * time.Minute).UnixNano()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := telemetry.Default().GraphLaunch.Snapshot()
			code, _, raw := h.doLive(t, ts.URL, http.MethodPost, "/api/hooks/pre-invocation", map[string]any{
				"conversationId":       tc.conv,
				"invocationNum":        0,
				"lastUserInput":        "/nectere Verify sanity clamp ignores bogus clocks",
				"promptSubmitUnixNano": tc.nano,
			})
			mustDecodePreInv(t, code, raw, 2)
			mems := h.Swarms.MembershipsForConversation(tc.conv)
			if len(mems) != 1 {
				t.Fatalf("expected fast-start swarm for %s, got %+v", tc.name, mems)
			}
			rec := h.doRec(http.MethodPost, "/api/telemetry/graph-paint", map[string]any{
				"swarm_id":     mems[0].SwarmID,
				"kind":         "provisional",
				"origin":       "navigation",
				"milliseconds": 10.0,
			})
			if rec.Code != http.StatusNoContent {
				t.Fatalf("POST graph-paint: %d %s", rec.Code, rec.Body.String())
			}
			after := telemetry.Default().GraphLaunch.Snapshot()
			if after.PromptToInit.Count != before.PromptToInit.Count ||
				after.PromptToFirstAck.Count != before.PromptToFirstAck.Count ||
				after.FastStartHits != before.FastStartHits {
				t.Fatalf("%s polluted prompt telemetry: before=%+v after=%+v", tc.name, before, after)
			}
		})
	}
}

func TestFastStart_EndToEndPreInvocationToGraphPaintTelemetry(t *testing.T) {
	t.Setenv("NECTERE_MODEL_PROFILE_FILE", "")
	h := newServerTestHarness(t, true)
	ts := mustLiveServer(t, h.Handler)

	var beforePaint struct {
		PromptToGraph telemetry.GraphLaunchSnapshot `json:"prompt_to_graph"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/graph-paint", nil, &beforePaint); code != http.StatusOK {
		t.Fatalf("GET /api/telemetry/graph-paint (before) code=%d", code)
	}
	var beforeTele struct {
		GraphLaunchToAck telemetry.GraphLaunchSnapshot `json:"graph_launch_to_ack"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry", nil, &beforeTele); code != http.StatusOK {
		t.Fatalf("GET /api/telemetry (before) code=%d", code)
	}

	t0 := time.Now().Add(-20 * time.Millisecond)
	code, _, raw := h.doLive(t, ts.URL, http.MethodPost, "/api/hooks/pre-invocation", map[string]any{
		"conversationId":       "conv-e2e-prompt-paint",
		"rootConversationId":   "conv-e2e-prompt-paint",
		"invocationNum":        0,
		"host":                 "antigravity",
		"lastUserInput":        "/nectere End-to-end prompt-to-paint telemetry verification",
		"promptSubmitUnixNano": t0.UnixNano(),
	})
	mustDecodePreInv(t, code, raw, 2)

	mems := h.Swarms.MembershipsForConversation("conv-e2e-prompt-paint")
	if len(mems) != 1 || mems[0].Role != swarm.RoleCoordinator {
		t.Fatalf("unexpected memberships: %+v", mems)
	}
	swarmID := mems[0].SwarmID

	// After PreInvocation fast-start InitSwarm: prompt_to_init and fast_start_hits incremented;
	// prompt_to_first_ack must NOT increment until POST /api/telemetry/graph-paint arrives.
	mid := telemetry.Default().GraphLaunch.Snapshot()
	if mid.PromptToInit.Count-beforePaint.PromptToGraph.PromptToInit.Count != 1 {
		t.Fatalf("prompt_to_init delta after fast-start = %d, want 1", mid.PromptToInit.Count-beforePaint.PromptToGraph.PromptToInit.Count)
	}
	if mid.FastStartHits-beforePaint.PromptToGraph.FastStartHits != 1 {
		t.Fatalf("fast_start_hits delta after fast-start = %d, want 1", mid.FastStartHits-beforePaint.PromptToGraph.FastStartHits)
	}
	if mid.PromptToFirstAck.Count != beforePaint.PromptToGraph.PromptToFirstAck.Count {
		t.Fatalf("prompt_to_first_ack incremented prematurely before graph-paint ack: before=%+v mid=%+v", beforePaint.PromptToGraph, mid)
	}

	// Post provisional then authoritative graph-paint acks; prompt_to_first_ack must increment exactly once.
	for _, sample := range []map[string]any{
		{"swarm_id": swarmID, "kind": "provisional", "origin": "navigation", "milliseconds": 14.5},
		{"swarm_id": swarmID, "kind": "authoritative", "origin": "navigation", "milliseconds": 38.0},
	} {
		rec := h.doRec(http.MethodPost, "/api/telemetry/graph-paint", sample)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("POST /api/telemetry/graph-paint(%v) code=%d body=%s", sample["kind"], rec.Code, rec.Body.String())
		}
	}
	totalElapsed := time.Since(t0)

	var afterPaint struct {
		PromptToGraph telemetry.GraphLaunchSnapshot `json:"prompt_to_graph"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry/graph-paint", nil, &afterPaint); code != http.StatusOK {
		t.Fatalf("GET /api/telemetry/graph-paint (after) code=%d", code)
	}
	var afterTele struct {
		GraphLaunchToAck telemetry.GraphLaunchSnapshot `json:"graph_launch_to_ack"`
	}
	if code := h.recJSON(t, http.MethodGet, "/api/telemetry", nil, &afterTele); code != http.StatusOK {
		t.Fatalf("GET /api/telemetry (after) code=%d", code)
	}

	checkDeltas := func(label string, before, after telemetry.GraphLaunchSnapshot) {
		t.Helper()
		if after.PromptToInit.Count-before.PromptToInit.Count != 1 {
			t.Fatalf("%s prompt_to_init delta=%d, want 1 (before=%+v after=%+v)", label, after.PromptToInit.Count-before.PromptToInit.Count, before, after)
		}
		if after.PromptToFirstAck.Count-before.PromptToFirstAck.Count != 1 {
			t.Fatalf("%s prompt_to_first_ack delta=%d, want 1 (before=%+v after=%+v)", label, after.PromptToFirstAck.Count-before.PromptToFirstAck.Count, before, after)
		}
		if after.FastStartHits-before.FastStartHits != 1 {
			t.Fatalf("%s fast_start_hits delta=%d, want 1 (before=%+v after=%+v)", label, after.FastStartHits-before.FastStartHits, before, after)
		}
		if after.First.Count-before.First.Count != 1 || after.Provisional.Count-before.Provisional.Count != 1 || after.Authoritative.Count-before.Authoritative.Count != 1 {
			t.Fatalf("%s launch-to-ack deltas mismatch: before=%+v after=%+v", label, before, after)
		}
		if totalElapsed < time.Second && after.PromptUnder1s-before.PromptUnder1s != 1 {
			t.Fatalf("%s prompt_under_1s delta=%d, want 1 (elapsed=%v)", label, after.PromptUnder1s-before.PromptUnder1s, totalElapsed)
		}
	}
	checkDeltas("GET /api/telemetry/graph-paint", beforePaint.PromptToGraph, afterPaint.PromptToGraph)
	checkDeltas("GET /api/telemetry", beforeTele.GraphLaunchToAck, afterTele.GraphLaunchToAck)
}
