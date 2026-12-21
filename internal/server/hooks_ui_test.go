package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
)

type preInvHookPayload struct {
	InjectSteps []struct {
		SystemMessage *struct {
			SystemMessage string            `json:"systemMessage"`
			Metadata      map[string]string `json:"metadata"`
		} `json:"systemMessage"`
	} `json:"injectSteps"`
}

func preInvReq(t *testing.T, h *serverTestHarness, srvURL, convID string, invNum int, ws ...string) (int, []byte) {
	t.Helper()
	body := map[string]any{"conversationId": convID, "invocationNum": invNum}
	if len(ws) > 0 {
		body["workspacePaths"] = ws
	}
	code, _, out := h.doLive(t, srvURL, http.MethodPost, "/api/hooks/pre-invocation", body)
	return code, out
}

func assertEmptyPreInv(t *testing.T, h *serverTestHarness, srvURL, convID string, invNum int) {
	t.Helper()
	if code, out := preInvReq(t, h, srvURL, convID, invNum); code != http.StatusOK || strings.TrimSpace(string(out)) != "{}" {
		t.Fatalf("%q inv=%d expected {}, got %d %s", convID, invNum, code, out)
	}
}

func mustDecodePreInv(t *testing.T, code int, out []byte, wantLen int) preInvHookPayload {
	t.Helper()
	var parsed preInvHookPayload
	if code != http.StatusOK || json.Unmarshal(out, &parsed) != nil || len(parsed.InjectSteps) != wantLen {
		t.Fatalf("injectSteps mismatch (want %d): code=%d body=%s", wantLen, code, out)
	}
	return parsed
}

func TestHookUICache_BoundedLRUEviction(t *testing.T) {
	cache := newHookUICache(3)
	k1 := hookNoticeKey{convID: "c1", kind: hookNoticeSwarmPill, entityID: "s1"}
	k2 := hookNoticeKey{convID: "c1", kind: hookNoticeSwarmPill, entityID: "s2"}
	k3 := hookNoticeKey{convID: "c1", kind: hookNoticeSwarmPill, entityID: "s3"}
	k4 := hookNoticeKey{convID: "c1", kind: hookNoticeSwarmPill, entityID: "s4"}

	if !cache.markOnce(k1) || !cache.markOnce(k2) || !cache.markOnce(k3) ||
		cache.markOnce(k1) || !cache.markOnce(k4) || cache.markOnce(k1) || cache.markOnce(k3) {
		t.Fatalf("unexpected LRU eviction/promotion behavior")
	}
	cache2 := newHookUICache(3)
	for _, k := range []hookNoticeKey{k1, k2, k3, k1, k4} {
		_ = cache2.markOnce(k)
	}
	if !cache2.markOnce(k2) {
		t.Fatalf("expected LRU victim k2 to be evicted and re-accepted")
	}
}

func TestHandleHookPreInvocation_UserMarkdownSwarmPillAndDedup(t *testing.T) {
	t.Setenv(mcp.EnvSidecarHost, "")
	t.Setenv("NECTERE_MODEL_PROFILE_FILE", "")
	t.Cleanup(modelprofile.SetActiveForTest(modelprofile.PublicDefault()))

	wsDir := t.TempDir()
	h := newServerTestHarness(t, true, func(c *Config) { c.LS, c.Token = &stubLS{}, "tok-hooks-ui" })
	ts := mustLiveServer(t, h.Handler)

	coordConv := "conv-ui-coord"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{
		Title: "Tier3 UI\n`Board`", GoalPurpose: "Verify zero-token metadata.user_markdown PreInvocation UI cards",
		CoordinatorConvID: coordConv, WorkspaceURIs: []string{"file://" + wsDir},
	})
	if code, out := preInvReq(t, h, ts.URL, "conv-solo-guard", 0, wsDir); code != http.StatusOK || strings.Contains(string(out), "user_markdown") || strings.Contains(string(out), "Open Nectere Board") {
		t.Fatalf("solo non-member leak: %d %s", code, out)
	}
	for _, synth := range []string{"comlink:peer:1", "exec:" + snap.SwarmID + ":w1"} {
		assertEmptyPreInv(t, h, ts.URL, synth, 0)
	}

	code, out := preInvReq(t, h, ts.URL, coordConv, 0)
	sm := mustDecodePreInv(t, code, out, 1).InjectSteps[0].SystemMessage
	md := sm.Metadata["user_markdown"]
	wantPillPrefix := fmt.Sprintf("> **[Open Nectere Board](sidecar://nectere/dag_runner/?view=aux&swarm=%s)** · Swarm ", snap.SwarmID)
	if !strings.Contains(string(out), `"systemMessage":""`) || sm.SystemMessage != "" || !strings.HasPrefix(md, wantPillPrefix) || !strings.Contains(md, "`Tier3 UI 'Board'`") || strings.Contains(md, "\n") {
		t.Fatalf("unexpected swarm pill markdown: %+v raw=%s", sm, out)
	}
	assertEmptyPreInv(t, h, ts.URL, coordConv, 1)

	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "Run tests"})
	code, out = preInvReq(t, h, ts.URL, w1.ConversationID, 0)
	parsed := mustDecodePreInv(t, code, out, 2)
	if !strings.Contains(parsed.InjectSteps[0].SystemMessage.SystemMessage, "<nectere_board_delta") || len(parsed.InjectSteps[0].SystemMessage.Metadata) != 0 ||
		parsed.InjectSteps[1].SystemMessage.SystemMessage != "" || !strings.Contains(parsed.InjectSteps[1].SystemMessage.Metadata["user_markdown"], snap.SwarmID) {
		t.Fatalf("worker steps mismatch: %+v", parsed.InjectSteps)
	}
	assertEmptyPreInv(t, h, ts.URL, w1.ConversationID, 1)

	var ssParsed preInvHookPayload
	if code := h.liveJSON(t, ts.URL, http.MethodPost, "/api/hooks/session-start", map[string]any{"conversationId": coordConv}, &ssParsed); code != http.StatusOK || len(ssParsed.InjectSteps) != 1 || !strings.Contains(ssParsed.InjectSteps[0].SystemMessage.SystemMessage, "<nectere_member") {
		t.Fatalf("session-start mismatch: code=%d steps=%+v", code, ssParsed.InjectSteps)
	}
}

func TestHandleHookPreInvocation_AttentionDeepLinkAndFiltering(t *testing.T) {
	t.Setenv(mcp.EnvSidecarHost, "")
	t.Setenv("NECTERE_MODEL_PROFILE_FILE", "")
	t.Cleanup(modelprofile.SetActiveForTest(modelprofile.PublicDefault()))

	h := newServerTestHarness(t, true, func(c *Config) { c.LS, c.Token = &attentionStubLS{}, "tok-hooks-attn" })
	ts := mustLiveServer(t, h.Handler)
	coordConv := "conv-attn-coord"
	snap := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Attention Deep Link Test", GoalPurpose: "Verify human-gated Attention banners", CoordinatorConvID: coordConv})

	if code, out := preInvReq(t, h, ts.URL, coordConv, 0); code != http.StatusOK || !strings.Contains(string(out), "Open Nectere Board") {
		t.Fatalf("initial pill missing: %d %s", code, out)
	}
	srvMust(t, h.Swarms.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{
		ID: "esc-quarantine-1", Kind: swarm.EscalationKindEffectQuarantined, MemberName: "w1", TaskName: "t_deploy", Summary: "External effect quarantined\non step #4",
	}))

	code, out := preInvReq(t, h, ts.URL, coordConv, 1)
	sm := mustDecodePreInv(t, code, out, 1).InjectSteps[0].SystemMessage
	md := sm.Metadata["user_markdown"]
	wantLink := fmt.Sprintf("sidecar://nectere/dag_runner/?view=aux&swarm=%s", snap.SwarmID)
	if sm.SystemMessage != "" || !strings.HasPrefix(md, "> **Nectere Action Needed:** ") || !strings.Contains(md, "External effect quarantined on step #4") || !strings.Contains(md, "[Inspect in Nectere]("+wantLink+")") || strings.Contains(md, "\n") {
		t.Fatalf("unexpected attention banner: %+v", sm)
	}
	assertEmptyPreInv(t, h, ts.URL, coordConv, 2)

	// 0-ballot deadlocked Accord (and coordinator-only kinds) must NOT emit a Nectere Action Needed banner.
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v1", Role: swarm.RoleVerifier, Brief: "Voter 1", StartParked: true})
	_ = mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v2", Role: swarm.RoleVerifier, Brief: "Voter 2", StartParked: true})
	autoResFalse := false
	_, err := h.Swarms.OpenAccord(swarm.OpenAccordRequest{
		SwarmID: snap.SwarmID, CallerConvID: coordConv, GateID: "gate_ui_tie", Purpose: "Deadlock test",
		Voters: []string{"v1", "v2"}, AutoResolve: &autoResFalse, Options: []swarm.AccordOptionSpec{{ID: "opt_a", Title: "A"}, {ID: "opt_b", Title: "B"}},
	})
	srvMust(t, err)
	_, err = h.Swarms.ResolveAccord(swarm.ResolveAccordRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, GateID: "gate_ui_tie"})
	srvMust(t, err)
	if swarm.IsEscalatableAttentionKind("wake") || swarm.IsEscalatableAttentionKind("permission_resolved") ||
		swarm.IsEscalatableAttentionKind(swarm.EscalationKindAccordDeadlocked) || swarm.IsEscalatableAttentionKind(swarm.EscalationKindReworkExhausted) {
		t.Fatalf("routine and coordinator-only kinds must not escalate")
	}

	srvMust(t, h.Swarms.EmitEscalation(snap.SwarmID, swarm.AttentionEvent{
		ID: "esc-budget-ui-1", Kind: swarm.EscalationKindBudgetThreshold, MemberName: "w1", TaskName: "t_deploy", Summary: "Budget threshold 85% reached",
	}))
	code, out = preInvReq(t, h, ts.URL, coordConv, 3)
	parsed := mustDecodePreInv(t, code, out, 1)
	budMD := parsed.InjectSteps[0].SystemMessage.Metadata["user_markdown"]
	if parsed.InjectSteps[0].SystemMessage.SystemMessage != "" || !strings.Contains(budMD, "Budget threshold 85% reached") || !strings.Contains(budMD, wantLink) {
		t.Fatalf("budget escalation banner mismatch: %+v", parsed.InjectSteps)
	}

	_, err = h.Swarms.DismissSwarmAttention(snap.SwarmID, coordConv, "esc-budget-ui-1", "resolved")
	srvMust(t, err)
	vIdle := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v-idle", Role: swarm.RoleVerifier, Brief: "Idle", StartParked: true})
	if steps := h.Srv.buildPreInvocationUISteps(vIdle.ConversationID); len(steps) != 0 {
		t.Fatalf("idle member got %+v", steps)
	}

	v3 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v3", Role: swarm.RoleWorker, Brief: "Late active"})
	v3Steps := h.Srv.buildPreInvocationUISteps(v3.ConversationID)
	if len(v3Steps) != 2 {
		t.Fatalf("expected 2 steps for v3, got %+v", v3Steps)
	}
	if v3Text := v3Steps[0].SystemMessage.Metadata["user_markdown"] + "\n" + v3Steps[1].SystemMessage.Metadata["user_markdown"]; !strings.Contains(v3Text, "External effect quarantined") || strings.Contains(v3Text, "gate_ui_tie") {
		t.Fatalf("v3 mismatch: %q", v3Text)
	}

	_, err = h.Swarms.DismissSwarmAttention(snap.SwarmID, coordConv, "esc-quarantine-1", "handled")
	srvMust(t, err)
	v4 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: snap.SwarmID, CallerConvID: coordConv, Name: "v4", Role: swarm.RoleWorker, Brief: "Latest"})
	if v4Steps := h.Srv.buildPreInvocationUISteps(v4.ConversationID); len(v4Steps) != 1 || strings.Contains(v4Steps[0].SystemMessage.Metadata["user_markdown"], "Nectere Action Needed") {
		t.Fatalf("v4 mismatch: %+v", v4Steps)
	}
	_, err = h.Swarms.KillMember(context.Background(), snap.SwarmID, coordConv, "v3", true)
	srvMust(t, err)
	if got := h.Srv.buildPreInvocationUISteps(v3.ConversationID); len(got) != 0 {
		t.Fatalf("killed member got %+v", got)
	}
	if pill := formatSwarmBoardPill("swm-empty", "", true); !strings.Contains(pill, "Swarm `Nexum Swarm` (`swm-empty`)") {
		t.Fatalf("pill fallback: %q", pill)
	}
	if banner := formatAttentionBanner("swm-empty", swarm.AttentionEvent{Kind: "pending_permission", MemberName: "w9"}, true); !strings.Contains(banner, "pending_permission (@w9)") {
		t.Fatalf("banner fallback: %q", banner)
	}
	_, err = h.Swarms.FinishSwarm(snap.SwarmID, coordConv, swarm.SwarmStatusCompleted)
	srvMust(t, err)
	if got := h.Srv.buildPreInvocationUISteps(coordConv); len(got) != 0 {
		t.Fatalf("finished swarm got %+v", got)
	}
}

func TestHandleHookPreInvocation_ConcurrentDedupAndMultiSwarm(t *testing.T) {
	h := newServerTestHarness(t, true, func(c *Config) { c.LS, c.Token = &attentionStubLS{}, "tok-hooks-conc" })
	coordConv := "conv-conc-coord"
	s1 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Root Swarm", GoalPurpose: "Root", CoordinatorConvID: coordConv})
	w1 := mustSpawnMember(t, h.Swarms, swarm.SpawnMemberRequest{SwarmID: s1.SwarmID, CallerConvID: coordConv, Name: "w1", Role: swarm.RoleWorker, Brief: "Child"})
	_, err := h.Swarms.CreateTask(swarm.CreateTaskRequest{SwarmID: s1.SwarmID, CallerConvID: coordConv, Name: "t_child", Purpose: "Delegate", ReadOnly: true})
	srvMust(t, err)
	_, err = h.Swarms.ClaimTask(swarm.ClaimTaskRequest{SwarmID: s1.SwarmID, CallerConvID: w1.ConversationID, TaskName: "t_child"})
	srvMust(t, err)
	s2 := mustInitSwarm(t, h.Swarms, swarm.InitSwarmRequest{Title: "Child Swarm", GoalPurpose: "Child", CoordinatorConvID: w1.ConversationID, ParentSwarmID: s1.SwarmID, ParentTaskName: "t_child"})

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		collected []string
	)
	wg.Add(12)
	for range 12 {
		go func() {
			defer wg.Done()
			steps := h.Srv.buildPreInvocationUISteps(w1.ConversationID)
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
	joined := strings.Join(collected, "\n")
	if len(collected) != 2 || !strings.Contains(joined, s1.SwarmID) || !strings.Contains(joined, s2.SwarmID) {
		t.Fatalf("expected 2 unique swarm pills (%s, %s), got %d: %+v", s1.SwarmID, s2.SwarmID, len(collected), collected)
	}
}
