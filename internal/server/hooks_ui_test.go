package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/internal/swarm"
)

type preInvHookPayload struct {
	InjectSteps []struct {
		SystemMessage *struct {
			SystemMessage string            `json:"systemMessage"`
			Metadata      map[string]string `json:"metadata"`
		} `json:"systemMessage"`
	} `json:"injectSteps"`
}

func doPreInvocationReq(t *testing.T, srvURL, token string, body map[string]any) (int, []byte) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, srvURL+"/api/hooks/pre-invocation", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Sidecar-Token", token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, out
}

func TestHookUICache_BoundedLRUEviction(t *testing.T) {
	cache := newHookUICache(3)

	k1 := hookNoticeKey{convID: "c1", kind: hookNoticeSwarmPill, entityID: "s1"}
	k2 := hookNoticeKey{convID: "c1", kind: hookNoticeSwarmPill, entityID: "s2"}
	k3 := hookNoticeKey{convID: "c1", kind: hookNoticeSwarmPill, entityID: "s3"}
	k4 := hookNoticeKey{convID: "c1", kind: hookNoticeSwarmPill, entityID: "s4"}

	if !cache.markOnce(k1) || !cache.markOnce(k2) || !cache.markOnce(k3) {
		t.Fatalf("expected initial 3 distinct keys to mark as new")
	}
	// Duplicate call on k1 returns false AND promotes k1 to MRU so k2 becomes LRU victim.
	if cache.markOnce(k1) {
		t.Fatalf("expected duplicate k1 to return false")
	}
	// Inserting k4 at capacity 3 evicts k2 (LRU), while retaining k1 and k3.
	if !cache.markOnce(k4) {
		t.Fatalf("expected k4 to mark as new")
	}
	if cache.markOnce(k1) {
		t.Fatalf("expected k1 to remain cached after MRU touch")
	}
	if cache.markOnce(k3) {
		t.Fatalf("expected k3 to remain cached")
	}
	// Verify k2 was evicted right after k4 was inserted (before touching k1/k3 shifted LRU to k4).
	cache2 := newHookUICache(3)
	_ = cache2.markOnce(k1)
	_ = cache2.markOnce(k2)
	_ = cache2.markOnce(k3)
	_ = cache2.markOnce(k1)
	_ = cache2.markOnce(k4)
	if !cache2.markOnce(k2) {
		t.Fatalf("expected LRU victim k2 to be evicted and re-accepted")
	}
}

func TestHandleHookPreInvocation_UserMarkdownSwarmPillAndDedup(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	wsDir := t.TempDir()
	token := "tok-hooks-ui"

	swarmMgr, err := swarm.NewManager(stubLS{}, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swarmMgr.Close()

	coordConv := "conv-ui-coord"
	snap, err := swarmMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Tier3 UI\n`Board`",
		GoalPurpose:       "Verify zero-token metadata.user_markdown PreInvocation UI cards",
		CoordinatorConvID: coordConv,
		WorkspaceURIs:     []string{"file://" + wsDir},
	})
	if err != nil {
		t.Fatal(err)
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      token,
		LS:         stubLS{},
		Swarms:     swarmMgr,
	})
	defer srv.Close()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Solo non-member conversation sharing the exact workspace MUST NOT get swarm pill or attention cards.
	code, out := doPreInvocationReq(t, ts.URL, token, map[string]any{
		"conversationId": "conv-solo-guard",
		"workspacePaths": []string{wsDir},
		"invocationNum":  0,
	})
	if code != http.StatusOK {
		t.Fatalf("expected solo non-member conv HTTP 200, got %d %s", code, string(out))
	}
	if strings.Contains(string(out), "user_markdown") || strings.Contains(string(out), "Open Nectere Board") {
		t.Fatalf("solo non-member conv sharing workspace MUST NOT emit user_markdown UI cards, got: %s", string(out))
	}

	// 2. Synthetic comlink: / exec: conversation IDs MUST NOT emit UI cards.
	for _, synth := range []string{"comlink:peer:1", "exec:" + snap.SwarmID + ":w1"} {
		code, out = doPreInvocationReq(t, ts.URL, token, map[string]any{
			"conversationId": synth,
			"invocationNum":  0,
		})
		if code != http.StatusOK || strings.TrimSpace(string(out)) != "{}" {
			t.Fatalf("expected synthetic conv %q to return {}, got %d %s", synth, code, string(out))
		}
	}

	// 3. Coordinator with zero model board delta STILL emits zero-token Swarm Board Pill on first PreInvocation.
	code, out = doPreInvocationReq(t, ts.URL, token, map[string]any{
		"conversationId": coordConv,
		"invocationNum":  0,
	})
	if code != http.StatusOK {
		t.Fatalf("pre-invocation failed: %d %s", code, string(out))
	}
	if !strings.Contains(string(out), `"systemMessage":""`) {
		t.Fatalf("expected explicit empty systemMessage string for zero model tokens, got: %s", string(out))
	}
	var parsed preInvHookPayload
	if err := json.Unmarshal(out, &parsed); err != nil || len(parsed.InjectSteps) != 1 || parsed.InjectSteps[0].SystemMessage == nil {
		t.Fatalf("unexpected injectSteps payload: %s (err=%v)", string(out), err)
	}
	sm := parsed.InjectSteps[0].SystemMessage
	if sm.SystemMessage != "" {
		t.Fatalf("expected empty SystemMessage for 0 model tokens, got %q", sm.SystemMessage)
	}
	md := sm.Metadata["user_markdown"]
	wantPillPrefix := "> **[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux)** · Swarm "
	if !strings.HasPrefix(md, wantPillPrefix) || !strings.Contains(md, snap.SwarmID) || !strings.Contains(md, "`Tier3 UI 'Board'`") || strings.Contains(md, "\n") {
		t.Fatalf("unexpected swarm pill user_markdown: %q", md)
	}

	// 4. Repeat PreInvocation for same (convID, swarmID) is strictly deduplicated -> {}.
	code, out = doPreInvocationReq(t, ts.URL, token, map[string]any{
		"conversationId": coordConv,
		"invocationNum":  1,
	})
	if code != http.StatusOK || strings.TrimSpace(string(out)) != "{}" {
		t.Fatalf("expected duplicate PreInvocation to deduplicate to {}, got %d %s", code, string(out))
	}

	// 5. Spawn a worker: worker's first PreInvocation receives BOTH model delta AND appended UI-only Swarm Board Pill!
	w1, err := swarmMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        "Run tests",
	})
	if err != nil {
		t.Fatal(err)
	}
	code, out = doPreInvocationReq(t, ts.URL, token, map[string]any{
		"conversationId": w1.ConversationID,
		"invocationNum":  0,
	})
	if code != http.StatusOK {
		t.Fatalf("worker pre-invocation failed: %d %s", code, string(out))
	}
	parsed = preInvHookPayload{}
	if err := json.Unmarshal(out, &parsed); err != nil || len(parsed.InjectSteps) != 2 {
		t.Fatalf("expected 2 injectSteps (model delta + UI pill) on worker turn 0, got %d: %s (err=%v)", len(parsed.InjectSteps), string(out), err)
	}
	if !strings.Contains(parsed.InjectSteps[0].SystemMessage.SystemMessage, "<nectere_board_delta") {
		t.Fatalf("expected step 0 to carry model board delta, got %+v", parsed.InjectSteps[0].SystemMessage)
	}
	if len(parsed.InjectSteps[0].SystemMessage.Metadata) != 0 {
		t.Fatalf("expected model delta step to have no user_markdown metadata, got %+v", parsed.InjectSteps[0].SystemMessage.Metadata)
	}
	if parsed.InjectSteps[1].SystemMessage.SystemMessage != "" || !strings.Contains(parsed.InjectSteps[1].SystemMessage.Metadata["user_markdown"], snap.SwarmID) {
		t.Fatalf("expected step 1 to carry zero-token swarm pill, got %+v", parsed.InjectSteps[1].SystemMessage)
	}

	// Second worker turn skips UI pill cleanly.
	code, out = doPreInvocationReq(t, ts.URL, token, map[string]any{
		"conversationId": w1.ConversationID,
		"invocationNum":  1,
	})
	if code != http.StatusOK || strings.TrimSpace(string(out)) != "{}" {
		t.Fatalf("expected worker turn 1 to return {}, got %d %s", code, string(out))
	}

	// 6. handleHookSessionStart remains strictly backward-compatible (1 step, no extra UI step).
	rawSS, _ := json.Marshal(map[string]any{"conversationId": coordConv})
	ssReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/hooks/session-start", bytes.NewReader(rawSS))
	ssReq.Header.Set("X-Sidecar-Token", token)
	ssReq.Header.Set("Content-Type", "application/json")
	ssResp, err := http.DefaultClient.Do(ssReq)
	if err != nil {
		t.Fatal(err)
	}
	ssBody, _ := io.ReadAll(ssResp.Body)
	ssResp.Body.Close()
	var ssParsed preInvHookPayload
	if ssResp.StatusCode != http.StatusOK || json.Unmarshal(ssBody, &ssParsed) != nil || len(ssParsed.InjectSteps) != 1 || !strings.Contains(ssParsed.InjectSteps[0].SystemMessage.SystemMessage, "<nectere_member") {
		t.Fatalf("expected SessionStart to keep exactly 1 <nectere_member> step, got %d %s", ssResp.StatusCode, string(ssBody))
	}
}

func TestHandleHookPreInvocation_AttentionDeepLinkAndFiltering(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	token := "tok-hooks-attn"

	fakeLS := &attentionStubLS{}
	swarmMgr, err := swarm.NewManager(fakeLS, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swarmMgr.Close()

	coordConv := "conv-attn-coord"
	snap, err := swarmMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Attention Deep Link Test",
		GoalPurpose:       "Verify human-gated Attention banners in PreInvocation",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      token,
		LS:         fakeLS,
		Swarms:     swarmMgr,
	})
	defer srv.Close()
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Consume initial swarm pill on turn 0.
	code, out := doPreInvocationReq(t, ts.URL, token, map[string]any{
		"conversationId": coordConv,
		"invocationNum":  0,
	})
	if code != http.StatusOK || !strings.Contains(string(out), "Open Nectere Board") {
		t.Fatalf("expected initial swarm pill, got %d %s", code, string(out))
	}

	// Emit a routine non-escalatable escalation? EmitEscalation rejects non-escalatable kinds,
	// so verify real escalatable attention event (effect_quarantined) AND accord_deadlocked!
	if err := swarmMgr.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{
		ID:         "esc-quarantine-1",
		Kind:       swarm.EscalationKindEffectQuarantined,
		MemberName: "w1",
		TaskName:   "t_deploy",
		Summary:    "External effect quarantined\non step #4",
	}); err != nil {
		t.Fatalf("EmitEscalation: %v", err)
	}

	code, out = doPreInvocationReq(t, ts.URL, token, map[string]any{
		"conversationId": coordConv,
		"invocationNum":  1,
	})
	if code != http.StatusOK {
		t.Fatalf("pre-invocation failed: %d %s", code, string(out))
	}
	var parsed preInvHookPayload
	if err := json.Unmarshal(out, &parsed); err != nil || len(parsed.InjectSteps) != 1 {
		t.Fatalf("expected 1 attention UI injectStep, got %d %s (err=%v)", len(parsed.InjectSteps), string(out), err)
	}
	sm := parsed.InjectSteps[0].SystemMessage
	if sm.SystemMessage != "" {
		t.Fatalf("expected zero model tokens (empty systemMessage), got %q", sm.SystemMessage)
	}
	md := sm.Metadata["user_markdown"]
	wantLink := fmt.Sprintf("sidecar://nectere/dag_runner/?view=aux&swarm=%s", snap.SwarmID)
	if !strings.HasPrefix(md, "> **Nectere Action Needed:** ") ||
		!strings.Contains(md, "External effect quarantined on step #4") ||
		!strings.Contains(md, "[Inspect in Nectere]("+wantLink+")") ||
		strings.Contains(md, "\n") {
		t.Fatalf("unexpected attention banner user_markdown: %q", md)
	}

	// Repeat PreInvocation must NOT re-emit the same attention banner.
	code, out = doPreInvocationReq(t, ts.URL, token, map[string]any{
		"conversationId": coordConv,
		"invocationNum":  2,
	})
	if code != http.StatusOK || strings.TrimSpace(string(out)) != "{}" {
		t.Fatalf("expected repeat attention PreInvocation to return {}, got %d %s", code, string(out))
	}

	// Create a real accord_deadlocked pending AttentionEvent -> emits once with deep link.
	v1, err := swarmMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "v1",
		Role:         swarm.RoleVerifier,
		Brief:        "Voter 1",
		StartParked:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	v2, err := swarmMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "v2",
		Role:         swarm.RoleVerifier,
		Brief:        "Voter 2",
		StartParked:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	autoResFalse := false
	if _, err := swarmMgr.OpenAccord(swarm.OpenAccordRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		GateID:       "gate_ui_tie",
		Purpose:      "Deadlock test",
		Voters:       []string{"v1", "v2"},
		AutoResolve:  &autoResFalse,
		Options: []swarm.AccordOptionSpec{
			{ID: "opt_a", Title: "A"},
			{ID: "opt_b", Title: "B"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := swarmMgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: v1.ConversationID,
		GateID:       "gate_ui_tie",
		OptionID:     "opt_a",
		Rationale:    "A",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := swarmMgr.CastAccordBallot(swarm.CastBallotRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: v2.ConversationID,
		GateID:       "gate_ui_tie",
		OptionID:     "opt_b",
		Rationale:    "B",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := swarmMgr.ResolveAccord(swarm.ResolveAccordRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		GateID:       "gate_ui_tie",
	}); err != nil {
		t.Fatal(err)
	}

	code, out = doPreInvocationReq(t, ts.URL, token, map[string]any{
		"conversationId": coordConv,
		"invocationNum":  3,
	})
	if code != http.StatusOK {
		t.Fatalf("pre-invocation after accord deadlock failed: %d %s", code, string(out))
	}
	parsed = preInvHookPayload{}
	if err := json.Unmarshal(out, &parsed); err != nil || len(parsed.InjectSteps) != 2 {
		t.Fatalf("expected 2 steps (model accord_resolved delta + accord_deadlocked UI card), got %d %s (err=%v)", len(parsed.InjectSteps), string(out), err)
	}
	if parsed.InjectSteps[0].SystemMessage.SystemMessage == "" {
		t.Fatalf("expected step 0 model delta, got %+v", parsed.InjectSteps[0].SystemMessage)
	}
	deadlockMD := parsed.InjectSteps[1].SystemMessage.Metadata["user_markdown"]
	if parsed.InjectSteps[1].SystemMessage.SystemMessage != "" ||
		!strings.Contains(deadlockMD, "gate_ui_tie") ||
		!strings.Contains(deadlockMD, wantLink) {
		t.Fatalf("expected accord_deadlocked zero-token deep-link card, got %+v", parsed.InjectSteps[1].SystemMessage)
	}

	// Non-escalatable / already-resolved attention events are never emitted.
	if swarm.IsEscalatableAttentionKind("wake") || swarm.IsEscalatableAttentionKind("permission_resolved") {
		t.Fatalf("expected routine attention kinds to remain non-escalatable")
	}

	// Dismissing an attention event prevents a newly enrolled/unseen member from ever seeing it.
	curSnap, _ := swarmMgr.GetSwarm(snap.SwarmID)
	var deadlockID string
	for _, ev := range curSnap.Attention {
		if ev.Pending && ev.Kind == swarm.EscalationKindAccordDeadlocked {
			deadlockID = ev.ID
			break
		}
	}
	if deadlockID == "" {
		t.Fatalf("expected pending accord_deadlocked event")
	}
	if _, err := swarmMgr.DismissSwarmAttention(snap.SwarmID, coordConv, deadlockID, "resolved"); err != nil {
		t.Fatalf("DismissSwarmAttention: %v", err)
	}
	// Idle parked member with no active lease/review/open Accord gets 0 UI steps (not actively involved).
	vIdle, err := swarmMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "v-idle",
		Role:         swarm.RoleVerifier,
		Brief:        "Idle parked verifier",
		StartParked:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if idleSteps := srv.buildPreInvocationUISteps(vIdle.ConversationID); len(idleSteps) != 0 {
		t.Fatalf("expected 0 UI steps for idle parked member with no active assignment, got %+v", idleSteps)
	}

	// Active (working) late member v3 sees swarm pill + still-pending esc-quarantine-1, zero dismissed accord deadlock.
	v3, err := swarmMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "v3",
		Role:         swarm.RoleWorker,
		Brief:        "Late active worker",
		StartParked:  false,
	})
	if err != nil {
		t.Fatal(err)
	}
	v3Steps := srv.buildPreInvocationUISteps(v3.ConversationID)
	if len(v3Steps) != 2 {
		t.Fatalf("expected active late member v3 to see 2 steps (swarm pill + still-pending esc-quarantine-1, zero dismissed accord deadlock), got %d: %+v", len(v3Steps), v3Steps)
	}
	v3Combined := v3Steps[0].SystemMessage.Metadata["user_markdown"] + "\n" + v3Steps[1].SystemMessage.Metadata["user_markdown"]
	if !strings.Contains(v3Combined, "External effect quarantined") || strings.Contains(v3Combined, "gate_ui_tie") {
		t.Fatalf("unexpected v3Steps content: %q", v3Combined)
	}

	// Dismissing the remaining pending event yields only the swarm pill for a new active member v4.
	if _, err := swarmMgr.DismissSwarmAttention(snap.SwarmID, coordConv, "esc-quarantine-1", "handled"); err != nil {
		t.Fatalf("DismissSwarmAttention esc-quarantine-1: %v", err)
	}
	v4, err := swarmMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      snap.SwarmID,
		CallerConvID: coordConv,
		Name:         "v4",
		Role:         swarm.RoleWorker,
		Brief:        "Latest active worker",
		StartParked:  false,
	})
	if err != nil {
		t.Fatal(err)
	}
	v4Steps := srv.buildPreInvocationUISteps(v4.ConversationID)
	if len(v4Steps) != 1 || strings.Contains(v4Steps[0].SystemMessage.Metadata["user_markdown"], "Nectere Action Needed") {
		t.Fatalf("expected active late member v4 to see only swarm pill after all attention dismissed, got %+v", v4Steps)
	}

	// Killed member receives 0 UI steps even while swarm remains active.
	if _, err := swarmMgr.KillMember(ctx, snap.SwarmID, coordConv, "v3", true); err != nil {
		t.Fatal(err)
	}
	if got := srv.buildPreInvocationUISteps(v3.ConversationID); len(got) != 0 {
		t.Fatalf("expected 0 UI steps for killed member, got %+v", got)
	}

	// Empty title and empty attention summary fall back cleanly without breaking markdown.
	if pill := formatSwarmBoardPill("swm-empty", ""); !strings.Contains(pill, "Swarm `Nexum Swarm` (`swm-empty`)") {
		t.Fatalf("unexpected empty-title pill fallback: %q", pill)
	}
	if banner := formatAttentionBanner("swm-empty", swarm.AttentionEvent{Kind: "pending_permission", MemberName: "w9"}); !strings.Contains(banner, "pending_permission (@w9)") {
		t.Fatalf("unexpected empty-summary attention fallback: %q", banner)
	}

	// Finishing swarm yields zero UI steps for subsequent invocations.
	if _, err := swarmMgr.FinishSwarm(snap.SwarmID, coordConv, swarm.SwarmStatusCompleted); err != nil {
		t.Fatal(err)
	}
	if got := srv.buildPreInvocationUISteps(coordConv); len(got) != 0 {
		t.Fatalf("expected 0 UI steps after swarm completed, got %+v", got)
	}
}

func TestHandleHookPreInvocation_ConcurrentDedupAndMultiSwarm(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	token := "tok-hooks-conc"

	fakeLS := &attentionStubLS{}
	swarmMgr, err := swarm.NewManager(fakeLS, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer swarmMgr.Close()

	coordConv := "conv-conc-coord"
	s1, err := swarmMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Root Swarm",
		GoalPurpose:       "Root goal",
		CoordinatorConvID: coordConv,
	})
	if err != nil {
		t.Fatal(err)
	}
	w1, err := swarmMgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: coordConv,
		Name:         "w1",
		Role:         swarm.RoleWorker,
		Brief:        "Sprout child swarm",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := swarmMgr.CreateTask(swarm.CreateTaskRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: coordConv,
		Name:         "t_child",
		Purpose:      "Delegate child",
		ReadOnly:     true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := swarmMgr.ClaimTask(swarm.ClaimTaskRequest{
		SwarmID:      s1.SwarmID,
		CallerConvID: w1.ConversationID,
		TaskName:     "t_child",
	}); err != nil {
		t.Fatal(err)
	}
	s2, err := swarmMgr.InitSwarm(ctx, swarm.InitSwarmRequest{
		Title:             "Child Swarm",
		GoalPurpose:       "Child goal",
		CoordinatorConvID: w1.ConversationID,
		ParentSwarmID:     s1.SwarmID,
		ParentTaskName:    "t_child",
	})
	if err != nil {
		t.Fatal(err)
	}

	srv := New(Config{
		PluginRoot: t.TempDir(),
		DataDir:    dir,
		Token:      token,
		LS:         fakeLS,
		Swarms:     swarmMgr,
	})
	defer srv.Close()

	// Concurrent calls for the same multi-swarm conversation must emit each swarm pill EXACTLY ONCE across all goroutines.
	const goroutines = 12
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		collected []string
	)
	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			steps := srv.buildPreInvocationUISteps(w1.ConversationID)
			mu.Lock()
			for _, st := range steps {
				if st.SystemMessage != nil {
					collected = append(collected, st.SystemMessage.Metadata["user_markdown"])
				}
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	if len(collected) != 2 {
		t.Fatalf("expected exactly 2 deduplicated swarm pills across %d concurrent calls, got %d: %+v", goroutines, len(collected), collected)
	}
	joined := strings.Join(collected, "\n")
	if !strings.Contains(joined, s1.SwarmID) || !strings.Contains(joined, s2.SwarmID) {
		t.Fatalf("expected both %s and %s in emitted pills, got:\n%s", s1.SwarmID, s2.SwarmID, joined)
	}
}
