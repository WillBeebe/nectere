package mcp

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nectere/v2/internal/swarm/modelprofile"
	"github.com/WillBeebe/nexum/v3/nex"
)

func testModelEnum(code string) string { return "MODEL_" + code }

// TestMain caps defaultPaillierPool at 1 key during internal/mcp tests so single
// threshold_paillier tests do not spawn 8x background 3072-bit keygen refill storms.
func TestMain(m *testing.M) {
	swarm.ConfigurePaillierKeyPool(1)
	os.Exit(m.Run())
}

func TestCallerHMAC_AntiSpoofingAndExecution(t *testing.T) {
	t.Parallel()
	h := newMCPTestHarness(t, func(e *Executor, _ *swarm.Manager) { e.Token = "super-secret-sidecar-token" })

	for _, tc := range []struct {
		name, tool, wantErr string
		args                map[string]any
	}{
		{"forged_unsigned", "nex_swarm_init", "invalid caller identity signature", map[string]any{"goal_purpose": "Spoof", CallerConvField: "conv-victim"}},
		{"forged_bad_sig", "nex_swarm_init", "invalid caller identity signature", map[string]any{"goal_purpose": "Spoof", CallerConvField: "conv-victim", CallerStepField: 5, CallerSigField: "deadbeef"}},
		{"missing_sig_mutation", "nex_task_create", "unverified caller identity", map[string]any{"name": "t1", "purpose": "Should fail"}},
	} {
		res := h.Exec.Execute(context.Background(), tc.tool, tc.args)
		if !res.IsError || !strings.Contains(res.Content[0].Text, tc.wantErr) {
			t.Fatalf("%s expected %q, got %+v", tc.name, tc.wantErr, res)
		}
	}

	h.mustCall(t, "conv-real-coord", "nex_swarm_init", map[string]any{"title": "Auth Verified Swarm", "goal_purpose": "Verify HMAC MCP flow"})
	sig2 := SignCaller(h.Token, "conv-real-coord", 8, "mcp_nectere_nectere_nex_task_create")
	if res := h.Exec.Execute(context.Background(), "mcp_nectere_nectere_nex_task_create", map[string]any{
		"name": "t1", "purpose": "Build feature", CallerConvField: "conv-real-coord", CallerStepField: 8, CallerSigField: sig2,
	}); res.IsError {
		t.Fatalf("prefixed tool call failed: %+v", res)
	}

	defs := ToolDefinitions()
	if len(defs) != 35 {
		t.Fatalf("expected 35 MCP tool definitions, got %d", len(defs))
	}
	found := make(map[string]bool, len(defs))
	for _, d := range defs {
		found[d.Name] = true
	}
	for _, want := range []string{"nex_accord_attest", "nex_blackboard_put", "nex_blackboard_query", "nex_accord_promote", "nex_workspace", "nex_scriptum", "nex_proof_export", "nex_external_effect", "nex_federation_peers", "nex_budget_transfer", "nex_steer", "nex_swarm_join", "nex_decision_eval", "nex_compute"} {
		if !found[want] {
			t.Fatalf("expected %s in ToolDefinitions", want)
		}
	}
}

func TestCallerHMAC_RotatingKeyAndTransitionFallback(t *testing.T) {
	t.Parallel()
	hmacKey := "persisted-hmac-key-0123456789abcdef0123456789abcdef"
	liveTok, prevTok := "live-bearer-token", "previous-bearer-token"
	h := newMCPTestHarness(t, func(e *Executor, _ *swarm.Manager) {
		e.Token, e.HMACKey, e.PreviousToken = liveTok, hmacKey, prevTok
		e.PreviousTokenExpiresAt = time.Now().Add(30 * time.Second)
	})
	coordConv := "conv-rot-coord"

	if res := h.callWithKey(hmacKey, coordConv, "nex_swarm_init", map[string]any{"title": "Rotating HMAC Swarm", "goal_purpose": "Verify rotating keys"}); res.IsError {
		t.Fatalf("HMACKey signature failed: %+v", res)
	}
	if res := h.callWithKey(prevTok, coordConv, "nex_task_create", map[string]any{"name": "t_prev", "purpose": "Grace"}); res.IsError {
		t.Fatalf("PreviousToken within grace window failed: %+v", res)
	}
	if res := h.callWithKey(liveTok, coordConv, "nex_task_create", map[string]any{"name": "t_tok", "purpose": "Fallback"}); res.IsError {
		t.Fatalf("Token transition fallback failed: %+v", res)
	}

	h.Exec.PreviousTokenExpiresAt = time.Now().Add(-2 * time.Second)
	for _, tc := range []struct{ name, key, task string }{
		{"expired_prev", prevTok, "t_expired"},
		{"wrong_key", "wrong-key", "t_bad"},
	} {
		if res := h.callWithKey(tc.key, coordConv, "nex_task_create", map[string]any{"name": tc.task, "purpose": "Fail"}); !res.IsError || !strings.Contains(res.Content[0].Text, "invalid caller identity signature") {
			t.Fatalf("%s expected invalid signature rejection, got %+v", tc.name, res)
		}
	}
}

func TestNexBoardRead_HardeningMetadataAndCursors(t *testing.T) {
	t.Parallel()
	h := newMCPTestHarness(t)
	coordConv := "conv-coord-mcp-board"
	h.mustCall(t, coordConv, "nex_swarm_init", map[string]any{
		"title": "MCP Board Hardening Swarm", "goal_purpose": "Test nex_board_read hardening across 500+ entries",
	})
	sid, ok := h.Mgr.SwarmIDForConversation(coordConv)
	if !ok {
		t.Fatal("failed O(1) SwarmIDForConversation lookup")
	}
	convs := h.spawnMap(t, coordConv, sid, nil, []map[string]any{{"name": "worker-1", "brief": "w1"}, {"name": "worker-2", "brief": "w2"}})
	w1Conv, w2Conv := convs["worker-1"], convs["worker-2"]

	const totalPosts = 520
	var wantTaskPosts, wantAccordPosts int
	for i := 1; i <= totalPosts; i++ {
		caller, taskName, gateID, txt := coordConv, "", "", fmt.Sprintf("MCP entry #%03d", i)
		if i%4 == 0 {
			caller = w1Conv
		}
		if i%12 == 0 {
			taskName = "t_hardening"
			wantTaskPosts++
		}
		if i%30 == 0 {
			gateID = "g_hardening"
			wantAccordPosts++
		}
		if i == totalPosts {
			txt += " @worker-2"
		}
		if _, err := h.Mgr.PostBoard(swarm.PostBoardRequest{SwarmID: sid, CallerConvID: caller, Text: txt, TaskName: taskName, AccordGateID: gateID}); err != nil {
			t.Fatalf("PostBoard(%d): %v", i, err)
		}
	}
	curSnap, _ := h.Mgr.GetSwarm(sid)
	headSeq := curSnap.BoardSeq
	if headSeq < 523 {
		t.Fatalf("expected headSeq >= 523, got %d", headSeq)
	}
	assertCursors := func(member string, wantRead, wantSeen uint64) {
		t.Helper()
		s, ok := h.Mgr.GetSwarm(sid)
		if !ok || s.Members[member] == nil {
			t.Fatalf("member %q missing", member)
		}
		if lr, lsp := s.Members[member].LastReadSeq, s.Members[member].LastSeenPromptSeq; lr != wantRead || lsp != wantSeen {
			t.Fatalf("%s cursors=(%d,%d), want (%d,%d)", member, lr, lsp, wantRead, wantSeen)
		}
	}
	w2Snap, _ := h.Mgr.GetSwarm(sid)
	w2InitRead, w2InitSeen := w2Snap.Members["worker-2"].LastReadSeq, w2Snap.Members["worker-2"].LastSeenPromptSeq
	if w2InitRead == 0 || w2InitSeen != w2InitRead {
		t.Fatalf("expected worker-2 post-spawn cursors initialized >0 and equal, got (%d,%d)", w2InitRead, w2InitSeen)
	}

	// 1. Default tail=50 compact read advances worker-1 cursor to headSeq; subsequent default auto-enables unread_only.
	tailRes := h.mustCall(t, w1Conv, "nex_board_read", map[string]any{"unread_only": false})
	header := strings.SplitN(tailRes.Content[0].Text, "\n", 2)[0]
	assertHasText(t, "default tail header", header, "mode=tail", "format=compact", fmt.Sprintf("head=#%d", headSeq), "returned=50", fmt.Sprintf("total_matching=%d", headSeq), "truncated=true", "has_more=false", fmt.Sprintf("omitted_count=%d", headSeq-50), fmt.Sprintf("omitted_before_seq=%d", headSeq-49), fmt.Sprintf("next_since_seq=%d", headSeq), "cursor_advanced=true")
	sc := tailRes.StructuredContent.(map[string]any)
	compactEntries := sc["entries"].([]CompactBoardEntry)
	if sc["head_seq"].(uint64) != headSeq || len(compactEntries) != 50 || compactEntries[0].Seq != headSeq-49 || compactEntries[49].Seq != headSeq {
		t.Fatalf("unexpected tail entries: head=%v len=%d", sc["head_seq"], len(compactEntries))
	}
	assertCursors("worker-1", headSeq, headSeq)
	if scU := h.sc(t, w1Conv, "nex_board_read", nil); scU["unread_only"] != true || scU["total_matching"] != 0 {
		t.Fatalf("expected unread_only=true with 0 new entries, got %+v", scU)
	}

	// 2. Filtered reads never advance worker-2 cursors.
	checkRead := func(name, conv string, args map[string]any, wantAdv, wantTrunc, wantMore bool, wantTotal int) map[string]any {
		t.Helper()
		m := h.sc(t, conv, "nex_board_read", args)
		if m["cursor_advanced"] != wantAdv || m["total_matching"] != wantTotal || m["truncated"] != wantTrunc || m["has_more"] != wantMore {
			t.Fatalf("%s read mismatch: %+v", name, m)
		}
		return m
	}
	scA := checkRead("author", w2Conv, map[string]any{"author": "worker-1", "unread_only": false, "limit": 25, "format": "full"}, false, true, false, totalPosts/4)
	if len(scA["entries"].([]swarm.BoardEntry)) != 25 || scA["omitted_count"] != totalPosts/4-25 {
		t.Fatalf("unexpected author filter entries: %+v", scA)
	}
	scT := checkRead("task", w2Conv, map[string]any{"task_name": "t_hardening", "tail": false, "limit": 10}, false, true, true, wantTaskPosts)
	if scT["mode"] != "forward" || scT["omitted_before_seq"] != uint64(0) {
		t.Fatalf("unexpected task filter StructuredContent: %+v", scT)
	}
	checkRead("accord", w2Conv, map[string]any{"accord_gate_id": "g_hardening"}, false, false, false, wantAccordPosts)
	checkRead("mention", w2Conv, map[string]any{"kinds": []string{"chat"}, "actions": []string{"post"}, "mention": "me"}, false, false, false, 1)
	scD := h.sc(t, w2Conv, "nex_board_read", map[string]any{"format": "digest", "kinds": []string{"chat"}})
	if _, hasEntries := scD["entries"]; hasEntries {
		t.Fatalf("digest format must omit entries: %+v", scD)
	}
	if dig, ok := scD["digest"].(*swarm.BoardDigest); !ok || dig == nil || dig.KindCounts["chat"] < totalPosts {
		t.Fatalf("unexpected BoardDigest: %+v", scD["digest"])
	}
	assertCursors("worker-2", w2InitRead, w2InitSeen)

	// 3. Forward pagination + channel/thread silent routing + fallback mode_note.
	scF := checkRead("forward", w2Conv, map[string]any{"since_seq": 0, "tail": false, "limit": 100}, true, true, true, int(headSeq))
	if scF["mode"] != "forward" || scF["tail_requested"] != false || scF["omitted_count"] != int(headSeq-100) || scF["omitted_before_seq"] != uint64(0) || scF["next_since_seq"] != uint64(100) {
		t.Fatalf("unexpected forward StructuredContent: %+v", scF)
	}
	assertCursors("worker-2", 100, 100)
	assertHasText(t, "BuildPreInvocationDelta", h.Mgr.BuildPreInvocationDelta(w2Conv), "MCP entry #520")

	w1PostSnap, _ := h.Mgr.GetSwarm(sid)
	w1PostRead := w1PostSnap.Members["worker-1"].LastReadSeq
	h.runAll(t, sid,
		stepMCP{coordConv, "nex_board_post", map[string]any{"text": "Silent contract update", "channel": "contracts", "thread_id": "th-contract", "intent": "contract", "ttl_hops": 3, "silent": true}},
		stepMCP{coordConv, "nex_board_post", map[string]any{"text": "Silent unsubscribed note", "channel": "secret-other", "silent": true}},
	)
	checkRead("channel", w1Conv, map[string]any{"channel": "contracts", "thread_id": "th-contract", "intent": "contract"}, false, false, false, 1)
	assertCursors("worker-1", w1PostRead, w1PostSnap.Members["worker-1"].LastSeenPromptSeq)
	w1Delta := h.Mgr.BuildPreInvocationDelta(w1Conv)
	if !strings.Contains(w1Delta, "Silent contract update") || strings.Contains(w1Delta, "Silent unsubscribed note") {
		t.Fatalf("unexpected recipient-routed silent delta:\n%s", w1Delta)
	}

	h.mustCall(t, coordConv, "nex_board_read", map[string]any{"since_seq": 0, "tail": false, "limit": 100})
	if block, _ := h.Mgr.CheckStopGuard(coordConv); !block {
		t.Fatalf("expected CheckStopGuard to block coordinator at 100 < %d", headSeq)
	}

	fbRes := h.mustCall(t, coordConv, "nex_board_read", map[string]any{"since_seq": 100, "tail": true, "limit": 120})
	fbHdr := strings.SplitN(fbRes.Content[0].Text, "\n", 2)[0]
	scFB := fbRes.StructuredContent.(map[string]any)
	note, _ := scFB["mode_note"].(string)
	assertHasText(t, "fallback hdr", fbHdr, "mode=forward", "tail=true ignored because since_seq>0")
	assertHasText(t, "fallback mode_note", note, "since_seq=0")
	if scFB["mode"] != "forward" || scFB["tail_requested"] != true || scFB["next_since_seq"] != uint64(220) ||
		scFB["omitted_before_seq"] != uint64(0) || scFB["has_more"] != true || scFB["cursor_advanced"] != true {
		t.Fatalf("unexpected tail+since_seq>0 fallback: %+v", scFB)
	}

	boardDef := assertToolProps(t, "nex_board_read", "limit", "tail")
	assertHasText(t, "board description", strings.ToLower(boardDef.Description), "unfiltered")
	props := boardDef.InputSchema["properties"].(map[string]any)
	assertHasText(t, "limit description", props["limit"].(map[string]any)["description"].(string), "default 50", "max 1000")
	assertHasText(t, "tail description", strings.ToLower(props["tail"].(map[string]any)["description"].(string)), "since_seq=0", "since_seq>0", "forward")
}

func TestArgAliasNormalization_AndSingleAccordInference(t *testing.T) {
	t.Parallel()
	h, coordConv := newMCPTestHarness(t), "conv-alias-coord"
	sid, convs := h.initWithMembers(t, coordConv, "Alias Test Swarm", "Test canonical arg alias normalization", nil, []map[string]any{{"name": "ver-a", "role": "verifier", "brief": "V"}, {"name": "dev-a", "role": "worker", "brief": "W"}})
	verConv, devConv := convs["ver-a"], convs["dev-a"]

	for _, tc := range []struct{ key, val, wantNote string }{
		{"message", "Hello via message alias", "message->text"},
		{"content", "Hello via content alias", "content->text"},
	} {
		h.mustText(t, coordConv, "nex_board_post", map[string]any{tc.key: tc.val, "silent": true}, tc.wantNote)
	}

	h.mustCall(t, coordConv, "nex_task_create", map[string]any{"name": "t_single_alias", "purpose": "Single", "required_witnesses": []string{"ver-a"}})
	h.mustCall(t, coordConv, "nex_task_create", map[string]any{"tasks": []map[string]any{{"name": "t_batch_alias", "purpose": "Batch", "required_witnesses": []string{"ver-a"}}}})
	snap, _ := h.Mgr.GetSwarm(sid)
	for _, tn := range []string{"t_single_alias", "t_batch_alias"} {
		if len(snap.Tasks[tn].RequiredWitnesses) != 1 || snap.Tasks[tn].RequiredWitnesses[0] != "ver-a" {
			t.Fatalf("%s witnesses not normalized: %+v", tn, snap.Tasks[tn].RequiredWitnesses)
		}
		h.mustCall(t, devConv, "nex_task_claim", map[string]any{"task_name": tn, "allow_multi_lease": true})
	}

	for _, tc := range []struct{ tn, key, note string }{
		{"t_single_alias", "output", "output->content"},
		{"t_batch_alias", "artifact", "artifact->content"},
	} {
		h.mustText(t, devConv, "nex_work_report", map[string]any{"task_name": tc.tn, tc.key: "body", "summary": tc.note}, tc.note)
	}
	for _, tc := range []struct {
		conv, tool string
		args       map[string]any
		want       string
	}{
		{verConv, "nex_witness_review", map[string]any{"task_name": "t_single_alias", "verdict": "reject", "rationale": "Blocking"}, "DISSENTED"},
		{verConv, "nex_witness_review", map[string]any{"reviews": []map[string]any{{"task_name": "t_batch_alias", "verdict": "dissent", "rationale": "Batch"}}}, "DISSENTED"},
		{coordConv, "nex_task_resolve", map[string]any{"task_name": "t_single_alias", "outcome": "reject", "rationale": "Rejected"}, "rationale->reason"},
		{coordConv, "nex_task_resolve", map[string]any{"tasks": []map[string]any{{"task_name": "t_batch_alias", "outcome": "reject", "rationale": "Batch rej"}}}, "rationale->reason"},
	} {
		h.mustText(t, tc.conv, tc.tool, tc.args, tc.want)
	}

	h.mustCall(t, coordConv, "nex_accord_open", map[string]any{
		"gate_id": "only_open_gate", "purpose": "Decide architecture", "voters": []string{"ver-a", "dev-a"},
		"allow_veto": true, "auto_resolve": false, "options": []map[string]any{{"id": "opt_a", "title": "A"}, {"id": "opt_b", "title": "B"}},
	})
	h.mustText(t, verConv, "nex_accord_vote", map[string]any{"choice": "opt_a", "rationale": "Inferred"}, "inferred sole open Accord")
	h.mustCall(t, coordConv, "nex_accord_open", map[string]any{
		"gate_id": "second_open_gate", "purpose": "Second", "voters": []string{"ver-a", "dev-a"},
		"auto_resolve": false, "options": []map[string]any{{"id": "yes", "title": "Yes"}},
	})
	h.assertErr(t, devConv, "nex_accord_vote", map[string]any{"option": "opt_a", "rationale": "Ambiguous"}, "multiple Accords are open")
	h.mustText(t, devConv, "nex_accord_vote", map[string]any{"accord_id": "only_open_gate", "option": "opt_a", "veto_option": "opt_b", "rationale": "Aliases"}, "accord_id->gate_id")
}

func TestWave1Dispatch_SpawnClaimReportArtifactReviewResolveWaitManageStatus(t *testing.T) {
	t.Parallel()
	h := newMCPTestHarness(t)
	brainDir := filepath.Join(h.Dir, "brain")
	h.Mgr.SetBrainDirForTests(brainDir)
	coordConv := "conv-w1-coord"
	sid := h.init(t, coordConv, "Wave 1 Full Dispatch", "Verify all Wave 1 MCP tools end-to-end", nil).SwarmID

	h.mustCall(t, coordConv, "nex_task_create", map[string]any{
		"tasks": []map[string]any{
			{"name": "lane_1", "purpose": "L1", "outputs": []string{"report"}, "witnesses": []string{"ver-1"}},
			{"name": "lane_2", "purpose": "L2", "witnesses": []string{"ver-1"}},
			{"name": "lane_3", "purpose": "L3", "witnesses": []string{"ver-1"}},
			{"name": "other_1", "purpose": "Other", "witnesses": []string{"ver-1"}},
		},
	})
	convs := h.spawnMap(t, coordConv, sid, map[string]any{"witness_pool": []string{"ver-1"}}, []map[string]any{
		{"name": "ver-1", "role": "verifier", "brief": "Verify lanes"},
		{"name": "dev-1", "role": "worker", "permission_policy": "bounded_research", "brief": "Execute lanes"},
		{"name": "dev-2", "role": "worker", "brief": "Secondary worker"},
	})
	snap, _ := h.Mgr.GetSwarm(sid)
	if !snap.Members["ver-1"].StartParked || snap.Members["ver-1"].State != swarm.MemberStateWaiting || snap.Members["dev-1"].PermissionPolicy != "bounded_research" {
		t.Fatalf("unexpected member setup: ver-1=%+v dev-1=%+v", snap.Members["ver-1"], snap.Members["dev-1"])
	}
	verConv, dev1Conv, dev2Conv := convs["ver-1"], convs["dev-1"], convs["dev-2"]

	partRes := h.call(coordConv, "nex_worker_spawn", map[string]any{
		"members": []map[string]any{{"name": "dev-3", "role": "worker", "brief": "New"}, {"name": "dev-1", "role": "worker", "brief": "Dup"}},
	})
	if partSC, ok := partRes.StructuredContent.(map[string]any); !partRes.IsError || !ok || partSC["partial"] != true || partSC["count"] != 1 {
		t.Fatalf("expected partial spawn preserving 1 member, got %+v", partRes)
	}

	claim1 := h.mustCall(t, dev1Conv, "nex_task_claim", map[string]any{"next_ready": true, "task_prefix": "lane_"})
	if cr := claim1.StructuredContent.(*swarm.ClaimTaskResult); !cr.Claimed || cr.Task == nil || cr.Task.Name != "lane_1" {
		t.Fatalf("expected lane_1 claimed: %+v", cr)
	}
	refActive := h.mustText(t, dev1Conv, "nex_wait", map[string]any{"wake_mode": "mentions"}, "Refused to park")
	if rsc := refActive.StructuredContent.(map[string]any); rsc["parked"] != false || rsc["has_blocking"] != true {
		t.Fatalf("expected non-delegated active-lease wait refusal by default, got %+v", refActive)
	}
	advWait := h.mustText(t, dev1Conv, "nex_wait", map[string]any{"wake_mode": "mentions", "allow_park_with_active_lease": true}, "advisory active lease")
	if advSC := advWait.StructuredContent.(map[string]any); advSC["parked"] != true || advSC["has_blocking"] != false {
		t.Fatalf("expected advisory active-lease park with allow_park_with_active_lease=true, got %+v", advWait)
	}
	h.mustCall(t, coordConv, "nex_task_claim", map[string]any{"claims": []map[string]any{{"task_name": "other_1", "assignee": "dev-2", "witnesses": []string{"ver-1"}}}})

	rep1 := h.mustText(t, dev1Conv, "nex_work_report", map[string]any{
		"task_name": "lane_1", "slot": "report", "content": "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ-lane1-artifact",
		"summary": "Completed lane_1", "claim_next_ready": true, "task_prefix": "lane_",
	}, "Remaining ready_tasks")
	if nc := rep1.StructuredContent.(map[string]any)["next_claim"].(*swarm.ClaimTaskResult); !nc.Claimed || nc.Task.Name != "lane_2" {
		t.Fatalf("unexpected compound report1: %+v", rep1)
	}
	h.mustCall(t, dev1Conv, "nex_work_report", map[string]any{"task_name": "lane_2", "content": "lane2-content-body", "summary": "Completed lane_2", "claim_next_ready": true, "task_prefix": "lane_"})
	if r3SC := h.sc(t, dev1Conv, "nex_work_report", map[string]any{"task_name": "lane_3", "content": "lane3-content-body", "summary": "Completed lane_3", "park": true, "wake_mode": "mentions"}); r3SC["parked"] != true || r3SC["has_blocking"] != false {
		t.Fatalf("expected compound park on lane_3: %+v", r3SC)
	}
	h.mustText(t, dev1Conv, "nex_task_claim", map[string]any{"next_ready": true, "task_prefix": "lane_"}, "queue_empty=true")

	refWait := h.mustText(t, verConv, "nex_wait", map[string]any{"wake_mode": "mentions"}, "Refused to park")
	if rsc := refWait.StructuredContent.(map[string]any); rsc["parked"] != false || rsc["has_blocking"] != true {
		t.Fatalf("expected wait refusal for ver-1: %+v", refWait)
	}

	art1SC := h.sc(t, verConv, "nex_artifact_read", map[string]any{"task_name": "lane_1", "slot": "report", "offset": 10, "max_bytes": 10})
	fullDig := art1SC["digest"].(string)
	if art1SC["content"] != "ABCDEFGHIJ" || art1SC["truncated"] != true || art1SC["slot"] != "report" {
		t.Fatalf("unexpected sliced artifact read: %+v", art1SC)
	}
	if p := h.sc(t, verConv, "nex_artifact_read", map[string]any{"digest": fullDig[:12]}); p["digest"] != fullDig {
		t.Fatalf("12-char prefix did not resolve to full digest: %+v", p)
	}
	if items := h.sc(t, verConv, "nex_artifact_read", map[string]any{"task_names": []string{"lane_2", "lane_3"}, "digests": []string{fullDig[:12]}, "max_bytes": 8})["artifacts"].([]ArtifactReadItem); len(items) != 3 || items[0].Content != "lane2-co" || items[1].Content != "lane3-co" || items[2].Content != "01234567" {
		t.Fatalf("unexpected batch artifacts: %+v", items)
	}
	h.mustText(t, verConv, "nex_board_read", map[string]any{"actions": []string{"work_reported"}, "include_preview": 16, "format": "full"}, "preview:")

	brSC := h.sc(t, verConv, "nex_witness_review", map[string]any{
		"reviews": []map[string]any{
			{"task_name": "lane_1", "dissent": false, "assessment": "ok1"},
			{"task_name": "lane_2", "dissent": false, "assessment": "ok2"},
			{"task_name": "lane_3", "dissent": true, "assessment": "revise3"},
		},
		"park": true, "wake_mode": "mentions",
	})
	if brSC["parked"] != true || brSC["has_blocking"] != false {
		t.Fatalf("expected ver-1 to park cleanly: %+v", brSC)
	}
	if accRes := h.mustCall(t, coordConv, "nex_task_resolve", map[string]any{"accept_all_reviewed": true, "reason": "Batch accept"}).StructuredContent.(*swarm.ResolveBatchResult); len(accRes.Resolved) != 2 {
		t.Fatalf("expected 2 clean accepted tasks: %+v", accRes)
	}
	if rejRec := h.mustCall(t, coordConv, "nex_task_resolve", map[string]any{"task_name": "lane_3", "outcome": "reject", "reason": "Fix", "auto_reclaim": true, "reassign_to": "dev-3"}).StructuredContent.(*swarm.TaskRecord); rejRec.Status != swarm.TaskStatusActive || rejRec.Generation != 2 || rejRec.Assignee != "dev-3" {
		t.Fatalf("unexpected reject/auto_reclaim result: %+v", rejRec)
	}
	h.mustText(t, coordConv, "nex_board_post", map[string]any{"text": "Heads up on lane_3", "notify": []string{"dev-2"}}, "notify=@dev-2")
	if disc, ok := h.sc(t, coordConv, "nex_swarm_status", nil)["discovery"].(*swarm.SwarmGoalDiscovery); !ok || disc == nil || len(disc.Tasks) == 0 {
		t.Fatalf("expected DiscoverSwarmGoal telemetry in status")
	}

	mustWriteFile(t, filepath.Join(brainDir, dev2Conv, ".system_generated", "logs", "transcript.jsonl"), []byte("{\"step\":1}\n"), 0o600)
	h.mustText(t, coordConv, "nex_worker_manage", map[string]any{"action": "kill", "kill_role": "worker"}, "archived_transcript:")
	finSnap := h.mustCall(t, coordConv, "nex_worker_manage", map[string]any{"action": "finish", "status": "completed", "kill_members": true, "force": true}).StructuredContent.(*swarm.SwarmSnapshot)
	if finSnap.Status != swarm.SwarmStatusCompleted || finSnap.Members["ver-1"].State != swarm.MemberStateKilled {
		t.Fatalf("unexpected finish state: %+v", finSnap)
	}
}

func TestWave1Dispatch_AccordPhase4AndAttest(t *testing.T) {
	t.Parallel()
	h, coordConv := newMCPTestHarness(t), "conv-p4-coord"
	sid, convs := h.initWithMembers(t, coordConv, "Phase 4 Accord Swarm", "Verify Phase 4 Accord guards, bindings, roles, proposals, and attest", nil, []map[string]any{{"name": "sec-ver", "role": "verifier", "brief": "Sec"}, {"name": "arch-ver", "role": "verifier", "brief": "Arch"}, {"name": "impl-dev", "role": "worker", "brief": "Dev"}})
	secConv, archConv, devConv := convs["sec-ver"], convs["arch-ver"], convs["impl-dev"]

	h.runAll(t, sid,
		stepMCP{coordConv, "nex_task_create", map[string]any{"name": "ev_audit", "purpose": "Audit", "witnesses": []string{"sec-ver"}}},
		stepMCP{coordConv, "nex_accord_open", map[string]any{
			"gate_id": "ship_gate", "purpose": "Decide release readiness", "privacy": "public",
			"allow_proposals": true, "require_proposal_close": true, "min_proposals": 1,
			"allow_veto": true, "veto_overridable": true, "override_weight": 3, "veto_allowed_roles": []string{"security"},
			"veto_require_evidence": false, "max_vetoes_per_actor": 1, "auto_resolve": true,
			"voters": []string{"sec-ver", "arch-ver", "impl-dev"}, "weights": map[string]int{"sec-ver": 2, "arch-ver": 1, "impl-dev": 1},
			"voter_roles":     map[string][]string{"sec-ver": {"security"}, "arch-ver": {"architecture"}, "impl-dev": {"engineering"}},
			"mandatory_roles": []map[string]any{{"role": "security", "min_approvals": 1}}, "evidence_tasks": []string{"ev_audit"},
			"quorum": 2, "min_participation_weight": 3, "min_approval_count": 2, "min_approval_weight": 2, "min_approval_margin_weight": 1,
			"options":         []map[string]any{{"id": "ship", "title": "Ship", "disposition": "continue", "extra_mandatory_roles": []string{"architecture"}}},
			"option_guards":   map[string]any{"ship": map[string]any{"all_of": []map[string]any{{"evidence_id": "ev_audit", "op": "attested"}, {"evidence_id": "ev_audit", "op": "outcome_in", "outcomes": []string{"accepted"}}, {"evidence_id": "ev_audit", "op": "no_witness_dissent"}}, "any_of": []map[string]any{{"evidence_id": "ev_audit", "op": "min_generation", "min_generation": 1}}}},
			"option_bindings": map[string]any{"ship": map[string]any{"kind": "disposition", "disposition": "continue"}},
		}},
		stepMCP{archConv, "nex_accord_propose", map[string]any{
			"gate_id": "ship_gate", "id": "hold_fix", "title": "Hold", "extra_mandatory_roles": []string{"security"},
			"guard":   map[string]any{"any_of": []map[string]any{{"evidence_id": "ev_audit", "op": "attested"}, {"evidence_id": "ev_audit", "op": "not_attested"}}},
			"binding": map[string]any{"kind": "disposition", "disposition": "remediate"},
		}},
		stepMCP{coordConv, "nex_accord_propose", map[string]any{"gate_id": "ship_gate", "close_proposals": true, "reason": "Done"}},
		stepMCP{devConv, "nex_task_claim", map[string]any{"task_name": "ev_audit"}},
		stepMCP{devConv, "nex_work_report", map[string]any{"task_name": "ev_audit", "content": "Clean", "summary": "Clean"}},
		stepMCP{secConv, "nex_witness_review", map[string]any{"task_name": "ev_audit", "dissent": false, "assessment": "OK"}},
		stepMCP{coordConv, "nex_task_resolve", map[string]any{"task_name": "ev_audit", "outcome": "accept", "reason": "Accepted"}},
		stepMCP{coordConv, "nex_accord_attest", map[string]any{"gate_id": "ship_gate", "task_name": "ev_audit"}},
	)
	for _, tc := range []struct{ conv, rat string }{{secConv, "Sec ok"}, {archConv, "Arch ok"}} {
		if v := h.sc(t, tc.conv, "nex_accord_vote", map[string]any{"gate_id": "ship_gate", "option_id": "ship", "rationale": tc.rat, "park": true}); v["parked"] != true {
			t.Fatalf("expected voter parked: %+v", v)
		}
	}
	accRec := h.mustCall(t, devConv, "nex_accord_vote", map[string]any{"gate_id": "ship_gate", "option_id": "ship", "rationale": "Dev ok"}).StructuredContent.(*swarm.AccordRecord)
	if accRec.Phase != nex.AccordPhaseDecided || accRec.Outcome == nil || accRec.Outcome.WinningOptionID != "ship" {
		t.Fatalf("expected ship_gate decided -> ship, got %+v", accRec)
	}
}

func TestToolDefinitions_PromptAndSkillContract(t *testing.T) {
	t.Parallel()
	defs := ToolDefinitions()
	toolProps := make(map[string]map[string]bool, len(defs))
	for _, d := range defs {
		rawProps, ok := d.InputSchema["properties"].(map[string]any)
		if strings.TrimSpace(d.Name) == "" || strings.TrimSpace(d.Description) == "" || d.InputSchema["type"] != "object" || !ok {
			t.Fatalf("invalid ToolDefinition: %+v", d)
		}
		propSet := make(map[string]bool, len(rawProps))
		for k := range rawProps {
			propSet[k] = true
		}
		toolProps[d.Name] = propSet
		if reqRaw, hasReq := d.InputSchema["required"]; hasReq {
			reqSlice, ok := reqRaw.([]string)
			if !ok {
				t.Fatalf("tool %q required is %T, want []string", d.Name, reqRaw)
			}
			for _, rk := range reqSlice {
				if !propSet[rk] {
					t.Fatalf("tool %q required key %q missing in properties", d.Name, rk)
				}
			}
		}
	}

	agentFiles, err := filepath.Glob(filepath.Join("..", "..", "agents", "*", "agent.md"))
	if err != nil || len(agentFiles) == 0 {
		t.Fatalf("glob agents/*/agent.md err=%v len=%d", err, len(agentFiles))
	}
	docFiles := append([]string{filepath.Join("..", "..", "skills", "nectere", "SKILL.md"), filepath.Join("..", "..", "pipelines", "nexum_swarm_sealed_accord.yaml")}, agentFiles...)
	callStartRe, paramRe := regexp.MustCompile(`\b(nex_[a-z_]+)\(`), regexp.MustCompile(`\b([a-z][a-z0-9_]*)\s*(?:=|:)`)
	totalCallsChecked, totalParamsChecked := 0, 0
	for _, path := range docFiles {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		text := string(raw)
		for _, loc := range callStartRe.FindAllStringSubmatchIndex(text, -1) {
			toolName := text[loc[2]:loc[3]]
			props := toolProps[toolName]
			if props == nil {
				t.Errorf("%s references unknown MCP tool %q", path, toolName)
				continue
			}
			totalCallsChecked++
			if argBody, ok := extractTopLevelCallArgs(text, loc[1]-1); ok {
				for _, pm := range paramRe.FindAllStringSubmatch(argBody, -1) {
					if !props[pm[1]] {
						t.Errorf("%s references %s(%s=...) not in properties", path, toolName, pm[1])
					} else {
						totalParamsChecked++
					}
				}
			}
		}
	}
	if totalCallsChecked < 20 || totalParamsChecked < 30 {
		t.Fatalf("unexpectedly few references (calls=%d, params=%d)", totalCallsChecked, totalParamsChecked)
	}
}

// extractTopLevelCallArgs finds the balanced ')' matching openIdx and strips strings and nested [...]/ {...} containers.
func extractTopLevelCallArgs(s string, openIdx int) (string, bool) {
	if openIdx < 0 || openIdx >= len(s) || s[openIdx] != '(' {
		return "", false
	}
	var b strings.Builder
	depthParen, depthSquare, depthBrace := 0, 0, 0
	for i := openIdx; i < len(s); i++ {
		c := s[i]
		if c == '"' || c == '\'' {
			if depthParen > 0 {
				b.WriteByte(' ')
			}
			for i++; i < len(s); i++ {
				if s[i] == '\\' && i+1 < len(s) {
					i++
				} else if s[i] == c {
					break
				}
			}
			continue
		}
		switch c {
		case '(':
			depthParen++
		case ')':
			if depthParen--; depthParen == 0 {
				return b.String(), true
			}
		case '[':
			depthSquare++
		case ']':
			if depthSquare > 0 {
				depthSquare--
			}
		case '{':
			depthBrace++
		case '}':
			if depthBrace > 0 {
				depthBrace--
			}
		default:
			if depthParen > 0 && depthSquare == 0 && depthBrace == 0 {
				b.WriteByte(c)
			}
		}
	}
	return "", false
}

func TestMCPKeyNormalizationAndErgonomics(t *testing.T) {
	t.Parallel()
	h := newMCPTestHarness(t)
	coordConv := "conv-ergo-coord"
	h.mustCall(t, coordConv, "nex_swarm_init", map[string]any{
		"Title": "Ergonomics Swarm", "GoalPurpose": "PascalCase normalization",
		"AutoSettle": true, "AutoEscalate": true, "DefaultWitnessStrategy": "cross_family", "DefaultWitnessCount": 2,
	})
	sid, _ := h.Mgr.SwarmIDForConversation(coordConv)
	h.mustText(t, coordConv, "nex_worker_spawn", map[string]any{"name": "fl", "role": "worker", "model": "flash-lite", "count": 2, "brief": "Fast"}, "Batch spawned **2**")
	snap, _ := h.Mgr.GetSwarm(sid)
	fl1Conv := snap.Members["fl-1"].ConversationID
	h.runAll(t, sid,
		stepMCP{coordConv, "nex_task_create", map[string]any{"tasks": []map[string]any{{"Name": "t0", "Purpose": "Root", "CostTier": "trivial"}, {"Name": "t1", "Purpose": "Dep", "CostTier": "standard", "DependsOn": []string{"t0"}}}}},
		stepMCP{coordConv, "nex_task_claim", map[string]any{"task_name": "t0", "assignee": "fl-1"}},
	)
	h.assertErr(t, fl1Conv, "nex_wait", map[string]any{"ToolName": "nex_work_report", "Arguments": `{"task_name":"t0","content":"hi"}`}, "wrong tool")
	h.mustText(t, fl1Conv, "nex_work_report", map[string]any{"Content": "exact json output", "Summary": "done", "Park": true}, "Committed WorkReport on `t0`")
	h.mustText(t, coordConv, "nex_worker_manage", map[string]any{"action": "model", "name": "fl-2", "model": "pro-next"}, "Switched @fl-2")
	h.mustText(t, coordConv, "nex_worker_spawn", map[string]any{"pools": []map[string]any{
		{"name": "vo", "role": "verifier", "model": "opus-low", "count": 2, "start_parked": true, "brief": "Anthropic"},
		{"name": "vg", "role": "verifier", "model": "flash-next", "count": 2, "start_parked": true, "brief": "Google"},
		{"name": "fn", "role": "worker", "model": "flash-next", "n": 2, "start_parked": true, "brief": "Workers"},
	}}, "Pool-spawned **6** members across 3 pools")
}

func TestModelsRoleTags_AndTaskCreateLiteAdvisory(t *testing.T) {
	t.Setenv("NECTERE_MODEL_PROFILE_FILE", "")
	t.Cleanup(modelprofile.SetActiveForTest(modelprofile.PublicDefault()))

	ls := &tkMCPStubLS{models: []lsclient.ModelInfo{
		{Label: "Gemini Flash Lite", ModelEnum: testModelEnum("GEMINI_FLASH_LITE"), QuotaPct: 92, AliasHints: []string{"flash-lite"}},
		{Label: "Gemini Flash Next", ModelEnum: testModelEnum("GEMINI_FLASH_NEXT"), QuotaPct: 80, AliasHints: []string{"flash-next"}},
		{Label: "Gemini Pro (High)", ModelEnum: testModelEnum("GEMINI_PRO_HIGH"), QuotaPct: 75, AliasHints: []string{"pro"}},
		{Label: "Gemini Pro Next", ModelEnum: testModelEnum("GEMINI_PRO_NEXT"), QuotaPct: 88, AliasHints: []string{"pro-next"}},
	}}
	h, coordConv := newMCPTestHarnessWithLS(t, ls, false), "conv-lite-coord"
	h.init(t, coordConv, "Lite Role & Advisory Test", "Verify ModelRoleTag and advisories", nil)

	h.mustText(t, coordConv, "nex_worker_manage", map[string]any{"action": "models"},
		"[trivial · primary lite]", "[standard · primary flash]", "[complex]", "[complex/critical · primary pro next]")

	batchRes := h.mustText(t, coordConv, "nex_task_create", map[string]any{"tasks": []map[string]any{
		{"name": "scout_repo", "purpose": "Scan repository layout"},
		{"name": "extract_tagged", "purpose": "Already tagged", "cost_tier": "trivial"},
		{"name": "impl_core", "purpose": "Implement core logic"},
	}}, "scout_repo", `cost_tier="trivial"`, "flash-lite")
	if strings.Contains(batchRes.Content[0].Text, "extract_tagged") {
		t.Fatalf("extract_tagged must not appear in advisory:\n%s", batchRes.Content[0].Text)
	}
	scMap := batchRes.StructuredContent.(map[string]any)
	if sugg := scMap["suggested_lite_tasks"].([]string); len(sugg) != 1 || sugg[0] != "scout_repo" {
		t.Fatalf("expected suggested_lite_tasks=[scout_repo], got %#v", sugg)
	}
	for _, r := range scMap["tasks"].([]*swarm.TaskRecord) {
		if (r.Name == "scout_repo" && r.CostTier != swarm.CostTierTrivial) || (r.Name == "impl_core" && r.CostTier != "") {
			t.Fatalf("unexpected CostTier on %s: %q", r.Name, r.CostTier)
		}
	}

	singleRes := h.mustText(t, coordConv, "nex_task_create", map[string]any{"name": "inventory_files", "purpose": "List owned files"}, `cost_tier="trivial"`, "flash-lite")
	if singleRes.StructuredContent.(*swarm.TaskRecord).CostTier != swarm.CostTierTrivial {
		t.Fatalf("single CostTier mismatch: %+v", singleRes)
	}
}

func TestModelCatalogDistinguishesUnreportedAndExhaustedQuota(t *testing.T) {
	t.Parallel()
	ls := &tkMCPStubLS{models: []lsclient.ModelInfo{
		{Label: "OpenAI Small", ModelEnum: "gpt-small", SupportedReasoningEfforts: []string{"low", "medium"}},
		{Label: "OpenAI Large", ModelEnum: "gpt-large", QuotaKnown: true, QuotaPct: 0},
	}}
	h := newMCPTestHarnessWithLS(t, ls, false)
	h.mustText(t, "catalog-reader", "nex_worker_manage", map[string]any{"action": "models"},
		"Available models:", "(`gpt-small`) — quota unavailable (reasoning efforts: low, medium)",
		"(`gpt-large`) — quota 0%")
}

func TestMultiSwarmDispatchRouting(t *testing.T) {
	t.Parallel()
	h := newMCPTestHarness(t)
	rootCoord := "conv-ms-root-coord"
	rootSnap := h.mustCall(t, rootCoord, "nex_swarm_init", map[string]any{
		"title": "Root Multi-Swarm", "goal_purpose": "Verify ResolveTargetSwarm and MarkWaitMulti",
		"auto_settle": false, "path_lease_mode": "downgrade_to_read_on_report",
		"recursion_policy": map[string]any{"max_depth": 3, "max_children_per_node": 4, "allow_parallel_branches": true},
		"tree_budget":      map[string]any{"max_tokens": 500000},
	}).StructuredContent.(*swarm.SwarmSnapshot)
	rootID := rootSnap.SwarmID
	if rootSnap.Recursion == nil || rootSnap.Recursion.MaxDepth != 3 || rootSnap.Budget == nil || rootSnap.Budget.MaxTokens != 500000 {
		t.Fatalf("recursion_policy/tree_budget not wired: %+v", rootSnap)
	}

	rootConvs := h.spawnMap(t, rootCoord, rootID, map[string]any{"pools": []map[string]any{
		{"name": "ver-a", "role": "verifier", "n": 1, "start_parked": true, "brief": "Shared verifier A", "subscriptions": []string{"domain:core"}},
		{"name": "w-parent", "role": "worker", "n": 1, "brief": "Parent worker", "subscriptions": []string{"domain:core"}},
	}}, nil)
	parentWorkerConv, sharedVerConv := rootConvs["w-parent"], rootConvs["ver-a"]

	h.runAll(t, rootID,
		stepMCP{rootCoord, "nex_task_create", map[string]any{"tasks": []map[string]any{
			{"name": "t_parent", "purpose": "Parent", "owned_paths": []string{"pkg/sub/**"}, "read_paths": []string{"docs/spec.md"}, "outputs": []string{"output", "test_patch"}, "witnesses": []string{"ver-a"}},
			{"name": "t_parent_ro", "purpose": "RO sibling", "read_only": true, "read_paths": []string{"docs/spec.md"}, "context_refs": []map[string]any{{"task_name": "t_parent", "slot": "output", "note": "advisory"}}, "witnesses": []string{"ver-a"}},
		}}},
		stepMCP{parentWorkerConv, "nex_task_claim", map[string]any{"task_name": "t_parent"}},
	)

	childSnap := h.mustCall(t, parentWorkerConv, "nex_swarm_init", map[string]any{
		"title": "Child S1", "goal_purpose": "Execute child subtasks", "parent_swarm_id": rootID, "parent_task_name": "t_parent",
		"inherit_verifiers": true, "idle_ttl_seconds": 600, "ttl_seconds": 1800, "budget_share": 2500, "path_envelope": []string{"pkg/sub/**"},
	}).StructuredContent.(*swarm.SwarmSnapshot)
	childID := childSnap.SwarmID
	if childSnap.Lineage == nil || childSnap.Lineage.Depth != 1 || childSnap.Lineage.ParentSwarmID != rootID {
		t.Fatalf("unexpected child lineage: %+v", childSnap.Lineage)
	}

	h.runAll(t, childID,
		stepMCP{parentWorkerConv, "nex_task_create", map[string]any{"name": "c1_impl", "purpose": "Child impl", "owned_paths": []string{"pkg/sub/a.go"}}},
		stepMCP{parentWorkerConv, "nex_task_create", map[string]any{"name": "c2_ro", "purpose": "Child ro", "read_only": true}},
		stepMCP{parentWorkerConv, "nex_worker_spawn", map[string]any{"name": "cw-1", "role": "worker", "brief": "Child worker"}},
	)
	childSnap, _ = h.Mgr.GetSwarm(childID)
	cw1Conv := childSnap.Members["cw-1"].ConversationID

	cbSC := h.mustCall(t, cw1Conv, "nex_task_claim", map[string]any{"allow_multi_lease": true, "claims": []map[string]any{{"swarm_id": childID, "task_name": "c1_impl"}, {"swarm_id": childID, "task_name": "c2_ro"}}}).StructuredContent.(*swarm.ClaimBatchResult)
	if len(cbSC.Claimed) != 2 || len(cbSC.Errors) > 0 {
		t.Fatalf("expected 2 claimed child tasks: %+v", cbSC)
	}
	h.assertErr(t, parentWorkerConv, "nex_worker_manage", map[string]any{"action": "finish", "swarm_id": rootID}, "only @coordinator")

	if c1SC := h.sc(t, cw1Conv, "nex_work_report", map[string]any{"swarm_id": childID, "task_name": "c1_impl", "content": "child c1 output bytes", "summary": "c1 done", "park": true}); c1SC["parked"] != false || c1SC["has_blocking"] != true {
		t.Fatalf("expected nex_work_report(park=true) refusal while c2_ro remains active: %+v", c1SC)
	}
	if c2SC := h.sc(t, cw1Conv, "nex_work_report", map[string]any{"swarm_id": childID, "task_name": "c2_ro", "content": "child c2 output bytes", "summary": "c2 done", "park": true}); c2SC["parked"] != true || c2SC["has_blocking"] != false {
		t.Fatalf("expected nex_work_report(park=true) clean park after c2_ro: %+v", c2SC)
	}

	if wmSC := h.mustCall(t, parentWorkerConv, "nex_wait", map[string]any{"swarm_id": "all"}).StructuredContent.(map[string]any); wmSC["parked"] != true {
		t.Fatalf("expected parentWorkerConv parked: %+v", wmSC)
	}
	rAfter, _ := h.Mgr.GetSwarm(rootID)
	cAfter, _ := h.Mgr.GetSwarm(childID)
	if rAfter.Members["w-parent"].WakeMode != swarm.WakeModeMentions || cAfter.Members[swarm.RoleCoordinator].WakeMode != swarm.WakeModeEvents {
		t.Fatalf("MarkWaitMulti wake modes mismatch: parent=%s child=%s", rAfter.Members["w-parent"].WakeMode, cAfter.Members[swarm.RoleCoordinator].WakeMode)
	}

	h.mustCall(t, rootCoord, "nex_worker_spawn", map[string]any{"name": "w-ro", "role": "worker", "brief": "RO worker", "task_name": "t_parent_ro"})
	rootSnap, _ = h.Mgr.GetSwarm(rootID)
	h.mustCall(t, rootSnap.Members["w-ro"].ConversationID, "nex_work_report", map[string]any{"task_name": "t_parent_ro", "content": "root ro output bytes", "summary": "ro done", "park": true})

	h.assertErr(t, sharedVerConv, "nex_swarm_status", map[string]any{}, "swarm_id")
	artStep2 := h.sc(t, sharedVerConv, "nex_artifact_read", map[string]any{"task_name": "c1_impl"})
	if artStep2["content"] != "child c1 output bytes" {
		t.Fatalf("Step 2 task_name routing mismatch: %+v", artStep2)
	}
	c2Dig := artStep2["digest"].(string)
	artItems := h.sc(t, sharedVerConv, "nex_artifact_read", map[string]any{
		"task_names": []map[string]any{{"task_name": "t_parent_ro", "swarm_id": rootID}, {"task_name": "c2_ro", "swarm_id": childID}},
		"digests":    []map[string]any{{"digest": c2Dig[:12], "swarm_id": childID}},
	})["artifacts"].([]ArtifactReadItem)
	if len(artItems) != 3 || artItems[0].Content != "root ro output bytes" || artItems[1].Content != "child c2 output bytes" || artItems[2].Content != "child c1 output bytes" {
		t.Fatalf("unexpected multi-swarm batch artifacts: %+v", artItems)
	}

	h.assertErr(t, sharedVerConv, "nex_witness_review", map[string]any{"swarm_id": rootID, "task_name": "t_parent_ro", "dissent": false, "assessment": "ok", "challenge_assessment": "cal"}, "split witness verdict")
	rbSC := h.sc(t, sharedVerConv, "nex_witness_review", map[string]any{
		"reviews": []map[string]any{{"swarm_id": rootID, "task_name": "t_parent_ro", "dissent": false, "assessment": "ok"}, {"swarm_id": childID, "task_name": "c1_impl", "dissent": false, "assessment": "ok"}, {"swarm_id": childID, "task_name": "c2_ro", "dissent": false, "assessment": "ok"}},
		"park":    true,
	})
	if rbSC["parked"] != true || len(rbSC["errors"].([]string)) != 0 {
		t.Fatalf("expected shared verifier parked cleanly: %+v", rbSC)
	}

	h.runAll(t, childID, stepMCP{parentWorkerConv, "nex_task_resolve", map[string]any{"accept_all_reviewed": true, "reason": "Child verified"}})
	h.runAll(t, rootID,
		stepMCP{parentWorkerConv, "nex_work_report", map[string]any{"task_name": "t_parent", "content": "parent integrated output", "additional_slots": map[string]string{"test_patch": "test diff content"}, "summary": "Parent complete", "auto_finish_children": true}},
		stepMCP{rootCoord, "nex_task_create", map[string]any{"name": "t_bf", "purpose": "block_fast", "dissent_policy": "block_fast", "witnesses": []string{"ver-a"}}},
		stepMCP{parentWorkerConv, "nex_task_claim", map[string]any{"task_name": "t_bf"}},
		stepMCP{parentWorkerConv, "nex_work_report", map[string]any{"task_name": "t_bf", "content": "bf body", "summary": "bf"}},
	)
	h.mustText(t, sharedVerConv, "nex_witness_review", map[string]any{"swarm_id": rootID, "task_name": "t_bf", "dissent": true, "assessment": "Blocking defect"}, "DISSENTED (blocking)")

	h.runAll(t, rootID,
		stepMCP{rootCoord, "nex_task_create", map[string]any{"name": "t_branch", "purpose": "Branch to prune", "owned_paths": []string{"pkg/branch/**"}, "witnesses": []string{"ver-a"}}},
		stepMCP{parentWorkerConv, "nex_task_claim", map[string]any{"task_name": "t_branch"}},
	)
	child2ID := h.init(t, parentWorkerConv, "Child S2 Prune", "Prune test branch", map[string]any{"parent_swarm_id": rootID, "parent_task_name": "t_branch"}).SwarmID
	prunedSnap := h.mustCall(t, rootCoord, "nex_worker_manage", map[string]any{"action": "prune", "swarm_id": child2ID, "reason": "losing branch", "keep_partial": true}).StructuredContent.(*swarm.SwarmSnapshot)
	if prunedSnap.Status != swarm.SwarmStatusPruned || prunedSnap.PruneReason != "losing branch" {
		t.Fatalf("unexpected pruned snapshot: %+v", prunedSnap)
	}

	h.assertErr(t, rootCoord, "nex_worker_manage", map[string]any{"action": "finish", "swarm_id": rootID, "status": "completed", "kill_members": true, "cascade": true}, "non-terminal task(s) remain")
	if rs, ok := h.Mgr.GetSwarm(rootID); !ok || rs.Status != swarm.SwarmStatusActive {
		t.Fatalf("expected root swarm still active: ok=%v snap=%+v", ok, rs)
	}
	h.mustCall(t, rootCoord, "nex_worker_manage", map[string]any{"action": "finish", "swarm_id": rootID, "status": "completed", "kill_members": true, "cascade": true, "force": true})
}

func TestBlackboardAndAccordPromoteMCPTools(t *testing.T) {
	t.Parallel()
	h, coordConv := newMCPTestHarness(t), "conv-bb-coord"
	rootID, convs := h.initWithMembers(t, coordConv, "Blackboard & Promote", "Verify blackboard & promote", nil, []map[string]any{{"name": "v-sec", "role": "verifier", "brief": "Sec"}, {"name": "v-arch", "role": "verifier", "brief": "Arch"}, {"name": "w-impl", "role": "worker", "brief": "Impl"}})
	vSecConv, vArchConv, wImplConv := convs["v-sec"], convs["v-arch"], convs["w-impl"]

	h.runAll(t, rootID,
		stepMCP{coordConv, "nex_blackboard_put", map[string]any{"id": "bb_contract_1", "kind": "contract", "domain": "auth", "title": "Require Ed25519 signature", "body": "All grants must be signed", "files": []string{"internal/auth/grant.go"}, "status": "confirmed", "notify_channel": "contracts"}},
		stepMCP{coordConv, "nex_task_create", map[string]any{"name": "t_auth", "purpose": "Auth subtask", "owned_paths": []string{"internal/auth/**"}, "witnesses": []string{"v-sec"}}},
		stepMCP{wImplConv, "nex_task_claim", map[string]any{"task_name": "t_auth"}},
	)
	childID := h.init(t, wImplConv, "Auth Child", "Investigate auth", map[string]any{"parent_swarm_id": rootID, "parent_task_name": "t_auth"}).SwarmID

	h.mustCall(t, wImplConv, "nex_blackboard_put", map[string]any{
		"swarm_id": childID, "id": "bb_child_hazard", "kind": "hazard", "domain": "auth",
		"title": "Nonce replay risk", "body": "Check nonce", "files": []string{"internal/auth/nonce.go"}, "promote_to_parent": true,
	})
	if qc := h.sc(t, wImplConv, "nex_blackboard_query", map[string]any{"swarm_id": childID, "file": "internal/auth/"})["entries"].([]swarm.BlackboardEntry); len(qc) < 2 {
		t.Fatalf("expected >=2 blackboard entries from child, got %d", len(qc))
	}
	if qRoot := h.sc(t, coordConv, "nex_blackboard_query", map[string]any{"swarm_id": rootID, "kind": "hazard", "domain": "auth"}); qRoot["count"] != 1 {
		t.Fatalf("expected 1 promoted hazard in root blackboard: %+v", qRoot)
	}
	h.mustCall(t, coordConv, "nex_worker_manage", map[string]any{"action": "finish", "swarm_id": childID})

	h.mustCall(t, coordConv, "nex_accord_open", map[string]any{
		"swarm_id": rootID, "gate_id": "brainstorm_auth", "purpose": "Brainstorm", "domain": "auth", "privacy": "public",
		"allow_proposals": true, "subcommittee_members": []string{"v-sec", "v-arch"}, "auto_resolve": true,
		"options": []map[string]any{{"id": "opt_ed25519", "title": "Ed25519"}, {"id": "opt_hmac", "title": "HMAC"}},
	})
	h.mustCall(t, coordConv, "nex_accord_propose", map[string]any{
		"swarm_id": rootID, "gate_id": "brainstorm_auth", "freeze_proposals": true, "reason": "Freeze options before voting",
	})
	h.runAll(t, rootID,
		stepMCP{vSecConv, "nex_accord_vote", map[string]any{"gate_id": "brainstorm_auth", "option_id": "opt_ed25519", "rationale": "Prefer Ed25519"}},
		stepMCP{vArchConv, "nex_accord_vote", map[string]any{"gate_id": "brainstorm_auth", "option_id": "opt_ed25519", "rationale": "Agree"}},
	)

	// Legacy sealed_paillier promotion must fail closed in V3.
	if errRes := h.Exec.Execute(context.Background(), "nex_accord_promote", map[string]any{
		CallerConvField: coordConv, "swarm_id": rootID, "source_gate_id": "brainstorm_auth", "target_gate_id": "ratify_v2_rejected",
		"privacy": "sealed_paillier",
	}); !errRes.IsError {
		t.Fatalf("expected sealed_paillier nex_accord_promote to fail closed, got %+v", errRes)
	}

	stage2 := h.mustCall(t, coordConv, "nex_accord_promote", map[string]any{
		"swarm_id": rootID, "source_gate_id": "brainstorm_auth", "target_gate_id": "ratify_auth", "title": "Ratify auth",
		"top_k": 2, "derive_from_tasks": []string{"t_auth"}, "voters": []string{"v-arch"}, "reveal_rationale_authors": false,
	}).StructuredContent.(*swarm.AccordRecord)
	if stage2.Privacy != swarm.BallotPrivacyTwoPhaseSealed || stage2.PolicyHash == "" || stage2.PromotedFromGateID != "brainstorm_auth" {
		t.Fatalf("unexpected promoted Stage-2 accord: %+v", stage2)
	}

	var ratified *swarm.AccordRecord
	for _, tc := range []struct{ conv, rat string }{
		{vSecConv, "Private sealed"}, {vArchConv, "Arch sealed"}, {wImplConv, "Impl sealed"},
	} {
		args := map[string]any{"swarm_id": rootID, "gate_id": "ratify_auth", "option_id": "opt_ed25519", "rationale": tc.rat}
		ratified = h.mustCall(t, tc.conv, "nex_accord_vote", args).StructuredContent.(*swarm.AccordRecord)
	}
	if ratified.Phase != nex.AccordPhaseDecided || len(ratified.ReleasedRationales) != 3 {
		t.Fatalf("expected Stage-2 decided with 3 rationales: %+v", ratified)
	}
}

func TestNexWorkspace_SchemaUnverifiedSwarmAndSoloFlows(t *testing.T) {
	t.Parallel()
	if len(ToolDefinitions()) != 35 {
		t.Fatalf("expected 35 tools, got %d", len(ToolDefinitions()))
	}
	wsDef := assertToolProps(t, "nex_workspace", "action", "workspace_uris", "ws_key", "label", "goal", "paths", "task_name", "include_matching_pkg_tests", "ttl_seconds", "kind", "title", "body", "status", "supersedes_id", "id", "to", "to_member", "text", "intent", "thread_id", "ttl_hops", "silent", "wake", "artifact_ref", "branch", "commit_sha", "since_seq", "unread_only", "path", "from", "limit", "include_dirty")
	actions := []string{"status", "join", "claim", "release", "note", "message", "read", "leave", "expand_lease"}
	if enumVals, ok := wsDef.InputSchema["properties"].(map[string]any)["action"].(map[string]any)["enum"].([]string); !ok || !slices.Equal(enumVals, actions) {
		t.Fatalf("unexpected nex_workspace.action enum %v", enumVals)
	}
	scriptumDef := assertToolProps(t, "nex_scriptum", "swarm_id", "task_name", "action", "path", "contributors", "backend", "replicated", "revision", "offset", "before", "after", "reason", "fari_id")
	scriptumActions := []string{"open", "read", "edit", "sync", "resolve", "report", "apply", "discard"}
	if enumVals, ok := scriptumDef.InputSchema["properties"].(map[string]any)["action"].(map[string]any)["enum"].([]string); !ok || !slices.Equal(enumVals, scriptumActions) {
		t.Fatalf("unexpected nex_scriptum.action enum %v", enumVals)
	}
	for tool, prop := range map[string]string{"nex_blackboard_query": "include_workspace_peers", "nex_worker_spawn": "scoped_paths", "nex_worker_manage": "allow_disjoint_dirty"} {
		assertToolProps(t, tool, prop)
	}

	wsURI, h := "file://"+initTestGitRepoMCP(t), newMCPTestHarness(t)
	wsArgs := func(act string, extra map[string]any) map[string]any {
		return mergeArgs(map[string]any{"action": act, "workspace_uris": []string{wsURI}}, extra)
	}
	if res := h.Exec.Execute(context.Background(), "nex_workspace", wsArgs("status", nil)); res.IsError {
		t.Fatalf("unverified status failed: %+v", res)
	}
	for _, act := range actions[1:] {
		if res := h.Exec.Execute(context.Background(), "nex_workspace", wsArgs(act, nil)); !res.IsError || !strings.Contains(res.Content[0].Text, "unverified caller identity") {
			t.Fatalf("expected unverified nex_workspace(%s) rejected: %+v", act, res)
		}
	}

	coordA, coordB := "conv-ws-coord-a", "conv-ws-coord-b"
	initA := h.mustCall(t, coordA, "nex_swarm_init", map[string]any{"title": "Swarm Alpha", "goal_purpose": "Refactor file_a", "workspace_uris": []string{wsURI}})
	if strings.Contains(initA.Content[0].Text, "Active Workspace Peers") {
		t.Fatalf("unexpected Active Workspace Peers footer with no peers")
	}
	swarmA := initA.StructuredContent.(*swarm.SwarmSnapshot).SwarmID
	h.runAll(t, swarmA,
		stepMCP{coordA, "nex_task_create", map[string]any{"name": "t_alpha", "purpose": "Work on file_a", "owned_paths": []string{"file_a.go"}}},
		stepMCP{coordA, "nex_worker_spawn", map[string]any{"name": "w-a", "brief": "Alpha worker", "task_name": "t_alpha"}},
	)

	initB := h.mustText(t, coordB, "nex_swarm_init", map[string]any{"title": "Swarm Beta", "goal_purpose": "Implement file_b", "workspace_uris": []string{wsURI}}, "Active Workspace Peers", swarmA)
	swarmB := initB.StructuredContent.(*swarm.SwarmSnapshot).SwarmID
	h.mustText(t, coordA, "nex_swarm_status", map[string]any{"swarm_id": swarmA}, "Active Workspace Peers", swarmB)
	h.assertErr(t, coordB, "nex_workspace", wsArgs("message", map[string]any{"swarm_id": swarmA, "to": swarmB, "text": "spoofed"}), "not authorized")
	h.assertErr(t, coordB, "nex_workspace", wsArgs("read", map[string]any{"swarm_id": swarmA}), "not authorized")

	if rep := h.mustCall(t, coordB, "nex_workspace", wsArgs("status", nil)).StructuredContent.(*swarm.WorkspaceStatusReport); len(rep.Swarms) != 2 {
		t.Fatalf("expected 2 swarms in workspace status, got %d", len(rep.Swarms))
	}
	if ev := h.mustCall(t, coordB, "nex_workspace", wsArgs("message", map[string]any{"to": swarmA, "intent": "request_reply", "paths": []string{"file_a.go"}, "text": "Need read access to file_a.go"})).StructuredContent.(*swarm.WorkspaceEvent); ev.FromSession != swarmB || ev.ToSession != swarmA {
		t.Fatalf("unexpected workspace message: %+v", ev)
	}
	if rr := h.mustCall(t, coordA, "nex_workspace", wsArgs("read", map[string]any{"unread_only": true})).StructuredContent.(*swarm.WorkspaceReadResult); !rr.CursorAdvanced || len(rr.Events) != 1 || rr.Events[0].Body != "Need read access to file_a.go" {
		t.Fatalf("unexpected ws readA: %+v", rr)
	}

	soloConv := "conv-solo-ws-1"
	if soloSess := h.mustCall(t, soloConv, "nex_workspace", wsArgs("join", map[string]any{activeconv.CallerRootConvField: "conv-solo-root-1", "label": "solo-helper", "goal": "Fix docs"})).StructuredContent.(*swarm.WorkspaceSoloSession); soloSess.RootConvID != "conv-solo-root-1" || soloSess.Label != "solo-helper" {
		t.Fatalf("unexpected solo session: %+v", soloSess)
	}
	if claimed := h.mustCall(t, soloConv, "nex_workspace", wsArgs("claim", map[string]any{"paths": []string{"docs/notes.md"}, "ttl_seconds": 300})).StructuredContent.(*swarm.WorkspaceSoloSession); len(claimed.SoftClaims) == 0 {
		t.Fatalf("missing soft claim on docs/notes.md")
	}
	h.mustCall(t, soloConv, "nex_workspace", wsArgs("note", map[string]any{"kind": "contract", "title": "Shared API schema", "body": "Keep snake_case", "paths": []string{"docs/notes.md"}}))

	bbEntries := h.sc(t, coordA, "nex_blackboard_query", map[string]any{"swarm_id": swarmA, "include_workspace_peers": true})["entries"].([]swarm.BlackboardEntry)
	if !slices.ContainsFunc(bbEntries, func(en swarm.BlackboardEntry) bool { return en.Title == "Shared API schema" }) {
		t.Fatalf("expected shared workspace note in blackboard query: %+v", bbEntries)
	}
	if rel := h.mustCall(t, soloConv, "nex_workspace", wsArgs("release", map[string]any{"paths": []string{"docs/notes.md"}})).StructuredContent.(*swarm.WorkspaceSoloSession); len(rel.SoftClaims) != 0 {
		t.Fatalf("expected SoftClaims cleared: %+v", rel)
	}
	h.mustCall(t, soloConv, "nex_workspace", wsArgs("leave", nil))
}

func TestWorkerSpawnScopedAndMergeChildDisjointDirtyMCP(t *testing.T) {
	t.Parallel()
	repoDir := initTestGitRepoMCP(t)
	mustWriteFile(t, filepath.Join(repoDir, "file_a.go"), []byte("package main\n// peer edit\n"), 0o644)
	mustWriteFile(t, filepath.Join(repoDir, "file_b.go"), []byte("package main\n// scoped dirty edit\n"), 0o644)

	h, coordConv := newMCPTestHarness(t, func(e *Executor, _ *swarm.Manager) { e.AllowUnverified = true }), "conv-scoped-coord"
	swarmID := h.mustUnverified(t, coordConv, "nex_swarm_init", map[string]any{
		"title": "Scoped Worktree Swarm", "goal_purpose": "Verify scoped worktree & merge_child", "workspace_uris": []string{"file://" + repoDir},
	}).StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	mem := h.mustUnverified(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": swarmID, "name": "w-wt", "workspace": "worktree",
		"brief": "Edit file_b", "scoped_paths": []string{"file_b.go"}, "include_dirty_paths": true,
	}).StructuredContent.(*swarm.MemberRecord)
	assertFileContains := func(path, sub string, want bool) {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil || strings.Contains(string(b), sub) != want {
			t.Fatalf("%s contains(%q)=%v want=%v err=%v", path, sub, strings.Contains(string(b), sub), want, err)
		}
	}
	if mem.Worktree == nil {
		t.Fatalf("expected worktree on %+v", mem)
	}
	assertFileContains(filepath.Join(mem.Worktree.Path, "file_b.go"), "scoped dirty edit", true)
	gitCommitTestFile(t, mem.Worktree.Path, "file_c.go", "package main\n// from worktree\n", "add file_c")
	if failMerge := h.unverified(coordConv, "nex_worker_manage", map[string]any{"swarm_id": swarmID, "action": "merge_child", "name": "w-wt", "allow_disjoint_dirty": false}); !failMerge.IsError {
		t.Fatalf("expected merge_child with allow_disjoint_dirty=false to fail")
	}
	h.mustUnverified(t, coordConv, "nex_worker_manage", map[string]any{"swarm_id": swarmID, "action": "merge_child", "name": "w-wt"})
	if _, err := os.Stat(filepath.Join(repoDir, "file_c.go")); err != nil {
		t.Fatalf("expected file_c.go merged: %v", err)
	}
	assertFileContains(filepath.Join(repoDir, "file_a.go"), "peer edit", true)

	mustWriteFile(t, filepath.Join(repoDir, "file_b.go"), []byte("package main\n// batch scoped dirty marker\n"), 0o600)
	batchMems := h.unvSC(t, coordConv, "nex_worker_spawn", map[string]any{
		"swarm_id": swarmID, "name": "w-batch", "n": 2, "workspace": "worktree",
		"brief": "Batch scoped", "scoped_paths": []string{"file_b.go"}, "include_dirty_paths": true,
	})["members"].([]*swarm.MemberRecord)
	if len(batchMems) != 2 {
		t.Fatalf("expected 2 batch members, got %d", len(batchMems))
	}
	for _, bm := range batchMems {
		if bm.Worktree == nil {
			t.Fatalf("missing worktree on %q", bm.Name)
		}
		assertFileContains(filepath.Join(bm.Worktree.Path, "file_b.go"), "batch scoped dirty marker", true)
		assertFileContains(filepath.Join(bm.Worktree.Path, "file_a.go"), "peer edit", false)
	}
}

func TestFormatWorkspaceStatusUnattributedLabel(t *testing.T) {
	t.Parallel()
	out := formatWorkspaceStatus(&swarm.WorkspaceStatusReport{
		WSKey: "/tmp/demo",
		DirtyFiles: []swarm.WorkspaceDirtyFile{
			{Path: "raw.txt", Owners: []string{"unattributed"}, Scope: "unattributed"},
			{Path: "engine.go", Owners: []string{"swm-1/@builder-1"}, Scope: "last_touched"},
		},
	})
	if strings.Contains(out, "unattributed (unattributed)") {
		t.Fatalf("unexpected unattributed (unattributed):\n%s", out)
	}
	assertHasText(t, "formatWorkspaceStatus", out, "- `raw.txt` -> unattributed\n", "- `engine.go` -> swm-1/@builder-1 (last_touched)\n")
}

func TestCL1_WorkerSpawnAutoTransportSchemaAndFallback(t *testing.T) {
	t.Parallel()
	props := assertToolProps(t, "nex_worker_spawn", "transport", "comlink_peer").InputSchema["properties"].(map[string]any)
	assertHasText(t, "transport desc", props["transport"].(map[string]any)["description"].(string), "auto")
	assertHasText(t, "comlink_peer desc", props["comlink_peer"].(map[string]any)["description"].(string), "auto")

	h, coordConv := newMCPTestHarness(t, func(e *Executor, _ *swarm.Manager) { e.AllowUnverified = true }), "conv-mcp-cl1"
	h.mustUnverified(t, coordConv, "nex_swarm_init", map[string]any{"title": "MCP CL1 Auto", "goal_purpose": "Verify transport=auto"})
	autoRes := h.mustUnverified(t, coordConv, "nex_worker_spawn", map[string]any{"name": "w-mcp-auto", "role": "worker", "transport": "auto", "comlink_peer": "auto", "brief": "auto"})
	if mem, ok := autoRes.StructuredContent.(*swarm.MemberRecord); !ok || mem.Transport != swarm.TransportLocal {
		t.Fatalf("expected fail-closed local fallback, got %+v", autoRes)
	}
	if forcedRes := h.unverified(coordConv, "nex_worker_spawn", map[string]any{"name": "w-mcp-comlink", "role": "worker", "transport": "comlink", "comlink_peer": "auto", "brief": "forced"}); !forcedRes.IsError {
		t.Fatalf("expected forced transport=comlink with 0 peers to error, got %+v", forcedRes)
	}
}

func TestAnnealingAndDepthDecayMCP_SchemaAndDispatch(t *testing.T) {
	t.Parallel()
	assertToolProps(t, "nex_swarm_init", "annealing_mode", "auto_depth_decay", "wtu_offload_ctx_tokens")
	spawnDef := assertToolProps(t, "nex_worker_spawn", "annealing_mode")
	memberItems := ResolveSchemaNode(spawnDef.InputSchema, spawnDef.InputSchema["properties"].(map[string]any)["members"].(map[string]any)["items"].(map[string]any))
	memberProps := memberItems["properties"].(map[string]any)
	if _, ok := memberProps["annealing_mode"]; !ok {
		t.Fatal("nex_worker_spawn.members.items schema missing annealing_mode")
	}

	wsURI, h := "file://"+initTestGitRepoMCP(t), newMCPTestHarness(t, func(e *Executor, _ *swarm.Manager) { e.AllowUnverified = true })
	defRes := h.mustUnverified(t, "conv-anneal-default", "nex_swarm_init", map[string]any{"title": "Default Annealing", "goal_purpose": "Defaults", "auto_settle": true})
	defSnap := defRes.StructuredContent.(*swarm.SwarmSnapshot)
	assertHasText(t, "default annealing", defRes.Content[0].Text, "mode=`balanced`", "auto_depth_decay=`true`")
	if defSnap.AnnealingMode != swarm.AnnealingModeBalanced || !defSnap.AutoDepthDecay || defSnap.WTUOffloadCtxTokens != swarm.DefaultWTUOffloadCtxTokens {
		t.Fatalf("unexpected default annealing: %+v", defSnap)
	}

	ovCoord := "conv-anneal-override"
	ovSnap := h.mustUnverified(t, ovCoord, "nex_swarm_init", map[string]any{
		"title": "Aggressive", "goal_purpose": "Overrides", "auto_settle": true,
		"annealing_mode": "aggressive", "auto_depth_decay": false, "wtu_offload_ctx_tokens": 48000, "workspace_uris": []string{wsURI},
	}).StructuredContent.(*swarm.SwarmSnapshot)
	if ovSnap.AnnealingMode != swarm.AnnealingModeAggressive || ovSnap.AutoDepthDecay || ovSnap.WTUOffloadCtxTokens != 48000 {
		t.Fatalf("unexpected override annealing: %+v", ovSnap)
	}

	if got := h.mustUnverified(t, ovCoord, "nex_worker_spawn", map[string]any{"swarm_id": ovSnap.SwarmID, "name": "w-single-off", "annealing_mode": "off", "brief": "off"}).StructuredContent.(*swarm.MemberRecord).AnnealingMode; got != swarm.AnnealingModeOff {
		t.Fatalf("single AnnealingMode = %q, want off", got)
	}
	for _, tc := range []struct {
		name  string
		extra map[string]any
		want  []string
	}{
		{"members", map[string]any{"annealing_mode": "balanced", "members": []map[string]any{{"name": "w-mix-inherit", "brief": "inh"}, {"name": "w-mix-off", "annealing_mode": "off", "brief": "off"}}}, []string{swarm.AnnealingModeBalanced, swarm.AnnealingModeOff}},
		{"pools", map[string]any{"annealing_mode": "balanced", "pools": []map[string]any{{"name": "p-agg", "annealing_mode": "aggressive", "n": 1, "brief": "agg"}, {"name": "p-top", "n": 1, "brief": "top"}}}, []string{swarm.AnnealingModeAggressive, swarm.AnnealingModeBalanced}},
		{"scoped_batch", map[string]any{"name": "w-scoped", "n": 2, "workspace": "worktree", "scoped_paths": []string{"README.md"}, "annealing_mode": "off", "brief": "scoped"}, []string{swarm.AnnealingModeOff, swarm.AnnealingModeOff}},
	} {
		mems := h.unvSC(t, ovCoord, "nex_worker_spawn", mergeArgs(map[string]any{"swarm_id": ovSnap.SwarmID}, tc.extra))["members"].([]*swarm.MemberRecord)
		for i, want := range tc.want {
			if mems[i].AnnealingMode != want {
				t.Fatalf("%s[%d] AnnealingMode = %q, want %q", tc.name, i, mems[i].AnnealingMode, want)
			}
		}
	}
}
