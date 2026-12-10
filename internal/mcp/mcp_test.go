package mcp

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func newSignedHelper(t *testing.T, exec *Executor, signKey string) func(convID, tool string, args map[string]any) CallResult {
	t.Helper()
	step := 1
	return func(convID, tool string, args map[string]any) CallResult {
		t.Helper()
		step++
		cp := make(map[string]any, len(args)+3)
		for k, v := range args {
			cp[k] = v
		}
		cp[CallerConvField] = convID
		cp[CallerStepField] = step
		cp[CallerSigField] = SignCaller(signKey, convID, step, tool)
		return exec.Execute(context.Background(), tool, cp)
	}
}

func TestCallerHMAC_AntiSpoofingAndExecution(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	token := "super-secret-sidecar-token"
	exec := &Executor{
		Swarms: mgr,
		Token:  token,
	}

	// 1. Forged _caller_conv_id without signature MUST fail closed.
	res := exec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"goal_purpose":  "Spoof test",
		CallerConvField: "conv-victim",
	})
	if !res.IsError || !strings.Contains(res.Content[0].Text, "invalid caller identity signature") {
		t.Fatalf("expected forged unsigned caller rejected, got %+v", res)
	}

	// 2. Forged signature MUST fail closed.
	res = exec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"goal_purpose":  "Spoof test",
		CallerConvField: "conv-victim",
		CallerStepField: 5,
		CallerSigField:  "deadbeef",
	})
	if !res.IsError || !strings.Contains(res.Content[0].Text, "invalid caller identity signature") {
		t.Fatalf("expected bad HMAC rejected, got %+v", res)
	}

	// 3. Valid HMAC stamp succeeds cleanly and initializes swarm!
	sig := SignCaller(token, "conv-real-coord", 7, "nex_swarm_init")
	res = exec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"title":         "Auth Verified Swarm",
		"goal_purpose":  "Verify HMAC MCP flow",
		CallerConvField: "conv-real-coord",
		CallerStepField: 7,
		CallerSigField:  sig,
	})
	if res.IsError {
		t.Fatalf("expected valid signed call to succeed, got %+v", res)
	}

	// 4. Missing signature on privileged mutation MUST fail closed.
	res = exec.Execute(context.Background(), "nex_task_create", map[string]any{
		"name":    "t1",
		"purpose": "Should be blocked without hook stamp",
	})
	if !res.IsError || !strings.Contains(res.Content[0].Text, "unverified caller identity") {
		t.Fatalf("expected unsigned mutation rejected, got %+v", res)
	}

	// 5. Prefix-stripped tool names (both short and plugin-namespaced) match HMAC identically.
	sig2 := SignCaller(token, "conv-real-coord", 8, "mcp_nectere_nectere_nex_task_create")
	res = exec.Execute(context.Background(), "mcp_nectere_nectere_nex_task_create", map[string]any{
		"name":          "t1",
		"purpose":       "Build feature",
		CallerConvField: "conv-real-coord",
		CallerStepField: 8,
		CallerSigField:  sig2,
	})
	if res.IsError {
		t.Fatalf("expected prefixed tool call to succeed, got %+v", res)
	}

	defs := ToolDefinitions()
	if len(defs) != 27 {
		t.Fatalf("expected 27 MCP tool definitions, got %d", len(defs))
	}
	found := make(map[string]bool, len(defs))
	for _, d := range defs {
		found[d.Name] = true
	}
	for _, want := range []string{"nex_accord_attest", "nex_blackboard_put", "nex_blackboard_query", "nex_accord_promote", "nex_workspace", "nex_proof_export", "nex_external_effect", "nex_federation_peers", "nex_budget_transfer", "nex_steer"} {
		if !found[want] {
			t.Fatalf("expected %s in ToolDefinitions", want)
		}
	}
}

func TestCallerHMAC_RotatingKeyAndTransitionFallback(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	hmacKey := "persisted-hmac-key-0123456789abcdef0123456789abcdef"
	liveTok := "live-bearer-token"
	prevTok := "previous-bearer-token"

	exec := &Executor{
		Swarms:                 mgr,
		Token:                  liveTok,
		HMACKey:                hmacKey,
		PreviousToken:          prevTok,
		PreviousTokenExpiresAt: time.Now().Add(30 * time.Second),
	}

	coordConv := "conv-rot-coord"
	// 1. Primary HMACKey signature succeeds.
	callHMAC := newSignedHelper(t, exec, hmacKey)
	if res := callHMAC(coordConv, "nex_swarm_init", map[string]any{
		"title":        "Rotating HMAC Swarm",
		"goal_purpose": "Verify rotating keys",
	}); res.IsError {
		t.Fatalf("HMACKey signature failed: %+v", res)
	}

	// 2. PreviousToken within grace window succeeds.
	callPrev := newSignedHelper(t, exec, prevTok)
	if res := callPrev(coordConv, "nex_task_create", map[string]any{
		"name":    "t_prev",
		"purpose": "Created during grace window",
	}); res.IsError {
		t.Fatalf("PreviousToken within grace window failed: %+v", res)
	}

	// 3. Transition fallback to current bearer e.Token when HMACKey is set succeeds.
	callTok := newSignedHelper(t, exec, liveTok)
	if res := callTok(coordConv, "nex_task_create", map[string]any{
		"name":    "t_tok",
		"purpose": "Created via bearer token transition fallback",
	}); res.IsError {
		t.Fatalf("Token transition fallback failed: %+v", res)
	}

	// 4. Expired PreviousToken MUST fail closed.
	exec.PreviousTokenExpiresAt = time.Now().Add(-2 * time.Second)
	if res := callPrev(coordConv, "nex_task_create", map[string]any{
		"name":    "t_expired",
		"purpose": "Should be rejected after grace expires",
	}); !res.IsError || !strings.Contains(res.Content[0].Text, "invalid caller identity signature") {
		t.Fatalf("expected expired PreviousToken rejected, got %+v", res)
	}

	// 5. Unknown/forged key MUST fail closed.
	callBad := newSignedHelper(t, exec, "wrong-key")
	if res := callBad(coordConv, "nex_task_create", map[string]any{
		"name":    "t_bad",
		"purpose": "Should fail closed",
	}); !res.IsError || !strings.Contains(res.Content[0].Text, "invalid caller identity signature") {
		t.Fatalf("expected unknown signing key rejected, got %+v", res)
	}
}

func TestNexBoardRead_HardeningMetadataAndCursors(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	token := "mcp-hardening-token"
	exec := &Executor{
		Swarms: mgr,
		Token:  token,
	}
	callSigned := newSignedHelper(t, exec, token)

	coordConv := "conv-coord-mcp-board"
	initRes := callSigned(coordConv, "nex_swarm_init", map[string]any{
		"title":        "MCP Board Hardening Swarm",
		"goal_purpose": "Test nex_board_read hardening across 500+ entries",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %+v", initRes)
	}
	sid, ok := mgr.SwarmIDForConversation(coordConv)
	if !ok {
		t.Fatal("failed O(1) SwarmIDForConversation lookup")
	}

	w1, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "worker-1",
		Brief:        "MCP board hardening worker 1",
	})
	if err != nil {
		t.Fatalf("SpawnMember(worker-1): %v", err)
	}
	w2, err := mgr.SpawnMember(ctx, swarm.SpawnMemberRequest{
		SwarmID:      sid,
		CallerConvID: coordConv,
		Name:         "worker-2",
		Brief:        "MCP board hardening worker 2",
	})
	if err != nil {
		t.Fatalf("SpawnMember(worker-2): %v", err)
	}

	// Populate 520 board entries across authors/tasks/accords.
	const totalPosts = 520
	wantW1Posts := 0
	wantTaskPosts := 0
	wantAccordPosts := 0
	for i := 1; i <= totalPosts; i++ {
		caller := coordConv
		if i%4 == 0 {
			caller = w1.ConversationID
			wantW1Posts++
		}
		taskName := ""
		if i%12 == 0 {
			taskName = "t_hardening"
			wantTaskPosts++
		}
		accordGate := ""
		if i%30 == 0 {
			accordGate = "g_hardening"
			wantAccordPosts++
		}
		txt := fmt.Sprintf("MCP entry #%03d", i)
		if i == totalPosts {
			txt += " @worker-2"
		}
		if _, err := mgr.PostBoard(swarm.PostBoardRequest{
			SwarmID:      sid,
			CallerConvID: caller,
			Text:         txt,
			TaskName:     taskName,
			AccordGateID: accordGate,
		}); err != nil {
			t.Fatalf("PostBoard(%d): %v", i, err)
		}
	}

	curSnap, ok := mgr.GetSwarm(sid)
	if !ok {
		t.Fatal("GetSwarm failed")
	}
	headSeq := curSnap.BoardSeq
	if headSeq < 523 {
		t.Fatalf("expected headSeq >= 523, got %d", headSeq)
	}

	getCursors := func(member string) (uint64, uint64) {
		t.Helper()
		s, ok := mgr.GetSwarm(sid)
		if !ok || s.Members[member] == nil {
			t.Fatalf("member %q missing", member)
		}
		return s.Members[member].LastReadSeq, s.Members[member].LastSeenPromptSeq
	}
	w2InitRead, w2InitSeen := getCursors("worker-2")
	if w2InitRead == 0 || w2InitSeen != w2InitRead {
		t.Fatalf("expected worker-2 post-spawn cursors initialized >0 and equal, got (%d,%d)", w2InitRead, w2InitSeen)
	}

	// 1. Default 500+ entry tail read via MCP (passing unread_only=false for initial tail check):
	//    defaults to limit=50, format=compact, lean StructuredContent.
	tailRes := callSigned(w1.ConversationID, "nex_board_read", map[string]any{"unread_only": false})
	if tailRes.IsError {
		t.Fatalf("default nex_board_read failed: %+v", tailRes)
	}
	header := strings.SplitN(tailRes.Content[0].Text, "\n", 2)[0]
	for _, wantSub := range []string{
		"mode=tail",
		"format=compact",
		fmt.Sprintf("head=#%d", headSeq),
		"returned=50",
		fmt.Sprintf("total_matching=%d", headSeq),
		"truncated=true",
		"has_more=false",
		fmt.Sprintf("omitted_count=%d", headSeq-50),
		fmt.Sprintf("omitted_before_seq=%d", headSeq-49),
		fmt.Sprintf("next_since_seq=%d", headSeq),
		"cursor_advanced=true",
	} {
		if !strings.Contains(header, wantSub) {
			t.Fatalf("default tail header missing %q:\n%s", wantSub, header)
		}
	}
	sc, ok := tailRes.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("expected map StructuredContent, got %T", tailRes.StructuredContent)
	}
	compactEntries, ok := sc["entries"].([]CompactBoardEntry)
	if !ok {
		t.Fatalf("expected compact StructuredContent entries to be []CompactBoardEntry, got %T", sc["entries"])
	}
	if sc["head_seq"].(uint64) != headSeq || len(compactEntries) != 50 || compactEntries[0].Seq != headSeq-49 || compactEntries[49].Seq != headSeq {
		t.Fatalf("unexpected tail StructuredContent entries/head: head=%v len=%d", sc["head_seq"], len(compactEntries))
	}
	if lr, lsp := getCursors("worker-1"); lr != headSeq || lsp != headSeq {
		t.Fatalf("expected worker-1 cursors=(%d,%d), got (%d,%d)", headSeq, headSeq, lr, lsp)
	}

	// 1b. Subsequent default read for worker-1 auto-enables unread_only=true since LastReadSeq > 0.
	unreadRes := callSigned(w1.ConversationID, "nex_board_read", map[string]any{})
	if unreadRes.IsError {
		t.Fatalf("unread_only default read failed: %+v", unreadRes)
	}
	scU := unreadRes.StructuredContent.(map[string]any)
	if scU["unread_only"] != true || scU["total_matching"] != 0 {
		t.Fatalf("expected unread_only=true with 0 new entries, got %+v", scU)
	}

	// 2. Filtered reads (author, task_name, accord_gate_id, kinds, actions, mention) must NEVER advance worker-2 cursors.
	filtAuthor := callSigned(w2.ConversationID, "nex_board_read", map[string]any{
		"author":      "worker-1",
		"unread_only": false,
		"limit":       25,
		"format":      "full",
	})
	if filtAuthor.IsError {
		t.Fatalf("filtered author read failed: %+v", filtAuthor)
	}
	scA := filtAuthor.StructuredContent.(map[string]any)
	fullEntries, ok := scA["entries"].([]swarm.BoardEntry)
	if !ok || len(fullEntries) != 25 {
		t.Fatalf("expected format=full to return 25 []swarm.BoardEntry, got %T len=%d", scA["entries"], len(fullEntries))
	}
	if scA["cursor_advanced"] != false || scA["total_matching"] != wantW1Posts || scA["truncated"] != true || scA["has_more"] != false || scA["omitted_count"] != wantW1Posts-25 {
		t.Fatalf("unexpected author filter StructuredContent: %+v", scA)
	}
	if lr, lsp := getCursors("worker-2"); lr != w2InitRead || lsp != w2InitSeen {
		t.Fatalf("author filter advanced worker-2 cursors: got (%d,%d), want (%d,%d)", lr, lsp, w2InitRead, w2InitSeen)
	}

	filtTask := callSigned(w2.ConversationID, "nex_board_read", map[string]any{
		"task_name": "t_hardening",
		"tail":      false,
		"limit":     10,
	})
	if filtTask.IsError {
		t.Fatalf("filtered task read failed: %+v", filtTask)
	}
	scT := filtTask.StructuredContent.(map[string]any)
	if scT["cursor_advanced"] != false || scT["mode"] != "forward" || scT["total_matching"] != wantTaskPosts || scT["truncated"] != true || scT["has_more"] != true || scT["omitted_before_seq"] != uint64(0) {
		t.Fatalf("unexpected task filter StructuredContent: %+v", scT)
	}

	filtAccord := callSigned(w2.ConversationID, "nex_board_read", map[string]any{
		"accord_gate_id": "g_hardening",
	})
	if filtAccord.IsError {
		t.Fatalf("filtered accord read failed: %+v", filtAccord)
	}
	scG := filtAccord.StructuredContent.(map[string]any)
	if scG["cursor_advanced"] != false || scG["total_matching"] != wantAccordPosts || scG["truncated"] != false || scG["has_more"] != false {
		t.Fatalf("unexpected accord filter StructuredContent: %+v", scG)
	}

	// Mention + kinds + actions filter & digest format (lean StructuredContent with no entries array).
	filtMention := callSigned(w2.ConversationID, "nex_board_read", map[string]any{
		"kinds":   []string{"chat"},
		"actions": []string{"post"},
		"mention": "me",
	})
	if filtMention.IsError {
		t.Fatalf("mention/kinds/actions read failed: %+v", filtMention)
	}
	scM := filtMention.StructuredContent.(map[string]any)
	if scM["cursor_advanced"] != false || scM["total_matching"] != 1 {
		t.Fatalf("expected 1 mention match for worker-2 without cursor advance, got %+v", scM)
	}

	digestRes := callSigned(w2.ConversationID, "nex_board_read", map[string]any{
		"format": "digest",
		"kinds":  []string{"chat"},
	})
	if digestRes.IsError {
		t.Fatalf("digest read failed: %+v", digestRes)
	}
	scD := digestRes.StructuredContent.(map[string]any)
	if _, hasEntries := scD["entries"]; hasEntries {
		t.Fatalf("digest format must omit entries array in StructuredContent: %+v", scD)
	}
	dig, ok := scD["digest"].(*swarm.BoardDigest)
	if !ok || dig == nil || dig.KindCounts["chat"] < totalPosts {
		t.Fatalf("unexpected BoardDigest: %+v", scD["digest"])
	}
	if lr, lsp := getCursors("worker-2"); lr != w2InitRead || lsp != w2InitSeen {
		t.Fatalf("filtered reads advanced worker-2 cursors: got (%d,%d), want (%d,%d)", lr, lsp, w2InitRead, w2InitSeen)
	}

	// 3. Explicit forward pagination (since_seq=0, tail=false, limit=100) advances cursor ONLY to #100.
	fwdW2 := callSigned(w2.ConversationID, "nex_board_read", map[string]any{
		"since_seq": 0,
		"tail":      false,
		"limit":     100,
	})
	if fwdW2.IsError {
		t.Fatalf("forward read failed: %+v", fwdW2)
	}
	scF := fwdW2.StructuredContent.(map[string]any)
	if scF["mode"] != "forward" || scF["tail_requested"] != false || scF["truncated"] != true || scF["has_more"] != true ||
		scF["omitted_count"] != int(headSeq-100) || scF["omitted_before_seq"] != uint64(0) ||
		scF["next_since_seq"] != uint64(100) || scF["cursor_advanced"] != true {
		t.Fatalf("unexpected forward StructuredContent: %+v", scF)
	}
	if lr, lsp := getCursors("worker-2"); lr != 100 || lsp != 100 {
		t.Fatalf("expected worker-2 cursors=(100,100), got (%d,%d)", lr, lsp)
	}
	if delta := mgr.BuildPreInvocationDelta(w2.ConversationID); !strings.Contains(delta, "MCP entry #520") {
		t.Fatalf("expected BuildPreInvocationDelta to still surface unread entries after forward page 1, got:\n%s", delta)
	}

	// Verify channel/thread_id/intent/ttl_hops posting & filtered channel reads do not advance LastReadSeq,
	// and passive subscribed silent:true channel posts appear in BuildPreInvocationDelta while unsubscribed silent posts stay hidden.
	w1PostRead, _ := getCursors("worker-1")
	if postRes := callSigned(coordConv, "nex_board_post", map[string]any{
		"text":      "Silent contract update",
		"channel":   "contracts",
		"thread_id": "th-contract",
		"intent":    "contract",
		"ttl_hops":  3,
		"silent":    true,
	}); postRes.IsError {
		t.Fatalf("channel silent nex_board_post failed: %+v", postRes)
	}
	if postRes := callSigned(coordConv, "nex_board_post", map[string]any{
		"text":    "Silent unsubscribed note",
		"channel": "secret-other",
		"silent":  true,
	}); postRes.IsError {
		t.Fatalf("unsubscribed silent nex_board_post failed: %+v", postRes)
	}
	chRead := callSigned(w1.ConversationID, "nex_board_read", map[string]any{
		"channel":   "contracts",
		"thread_id": "th-contract",
		"intent":    "contract",
	})
	if chRead.IsError {
		t.Fatalf("filtered channel nex_board_read failed: %+v", chRead)
	}
	chSC := chRead.StructuredContent.(map[string]any)
	if chSC["cursor_advanced"] != false || chSC["total_matching"] != 1 {
		t.Fatalf("expected channel filter to match 1 entry without advancing cursor: %+v", chSC)
	}
	if lr, _ := getCursors("worker-1"); lr != w1PostRead {
		t.Fatalf("filtered channel read advanced worker-1 LastReadSeq from %d to %d", w1PostRead, lr)
	}
	w1Delta := mgr.BuildPreInvocationDelta(w1.ConversationID)
	if !strings.Contains(w1Delta, "Silent contract update") || strings.Contains(w1Delta, "Silent unsubscribed note") {
		t.Fatalf("unexpected recipient-routed silent delta for worker-1:\n%s", w1Delta)
	}

	fwdCoord := callSigned(coordConv, "nex_board_read", map[string]any{
		"since_seq": 0,
		"tail":      false,
		"limit":     100,
	})
	if fwdCoord.IsError {
		t.Fatalf("coordinator forward read failed: %+v", fwdCoord)
	}
	if block, _ := mgr.CheckStopGuard(coordConv); !block {
		t.Fatalf("expected CheckStopGuard to still block coordinator after forward page 1 (100 < %d)", headSeq)
	}

	// 4. tail=true with since_seq>0 MUST fall back to forward mode and surface clear header/metadata note.
	fallbackRes := callSigned(coordConv, "nex_board_read", map[string]any{
		"since_seq": 100,
		"tail":      true,
		"limit":     120,
	})
	if fallbackRes.IsError {
		t.Fatalf("tail=true with since_seq>0 failed: %+v", fallbackRes)
	}
	fbHeader := strings.SplitN(fallbackRes.Content[0].Text, "\n", 2)[0]
	if !strings.Contains(fbHeader, "mode=forward") || !strings.Contains(fbHeader, "tail=true ignored because since_seq>0") {
		t.Fatalf("expected fallback mode note in header, got:\n%s", fbHeader)
	}
	scFB := fallbackRes.StructuredContent.(map[string]any)
	if scFB["mode"] != "forward" || scFB["tail_requested"] != true || scFB["next_since_seq"] != uint64(220) ||
		scFB["omitted_before_seq"] != uint64(0) || scFB["has_more"] != true || scFB["cursor_advanced"] != true {
		t.Fatalf("unexpected fallback StructuredContent: %+v", scFB)
	}
	if note, _ := scFB["mode_note"].(string); !strings.Contains(note, "since_seq=0") {
		t.Fatalf("expected mode_note explaining since_seq=0 in StructuredContent, got %+v", scFB["mode_note"])
	}

	// 5. Verify tools.go schema docs for nex_board_read align with Wave 1 defaults.
	var boardDef *ToolDef
	for _, d := range ToolDefinitions() {
		if d.Name == "nex_board_read" {
			cp := d
			boardDef = &cp
			break
		}
	}
	if boardDef == nil {
		t.Fatal("nex_board_read missing from ToolDefinitions")
	}
	if !strings.Contains(strings.ToLower(boardDef.Description), "unfiltered") {
		t.Fatalf("nex_board_read description must document unfiltered-only cursor advancement: %q", boardDef.Description)
	}
	props := boardDef.InputSchema["properties"].(map[string]any)
	limitDesc := props["limit"].(map[string]any)["description"].(string)
	tailDesc := props["tail"].(map[string]any)["description"].(string)
	if !strings.Contains(limitDesc, "default 50") || !strings.Contains(limitDesc, "max 1000") {
		t.Fatalf("limit schema description mismatch: %q", limitDesc)
	}
	if !strings.Contains(tailDesc, "since_seq=0") || !strings.Contains(tailDesc, "since_seq>0") || !strings.Contains(strings.ToLower(tailDesc), "forward") {
		t.Fatalf("tail schema description mismatch: %q", tailDesc)
	}
}

func TestArgAliasNormalization_AndSingleAccordInference(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	token := "alias-token"
	exec := &Executor{Swarms: mgr, Token: token}
	call := newSignedHelper(t, exec, token)

	coordConv := "conv-alias-coord"
	if res := call(coordConv, "nex_swarm_init", map[string]any{
		"title":        "Alias Test Swarm",
		"goal_purpose": "Test canonical arg alias normalization",
	}); res.IsError {
		t.Fatalf("init failed: %+v", res)
	}

	// Spawn verifier + worker.
	spawnRes := call(coordConv, "nex_worker_spawn", map[string]any{
		"members": []map[string]any{
			{"name": "ver-a", "role": "verifier", "brief": "Independent verifier"},
			{"name": "dev-a", "role": "worker", "brief": "Worker"},
		},
	})
	if spawnRes.IsError {
		t.Fatalf("mixed spawn failed: %+v", spawnRes)
	}
	sid, _ := mgr.SwarmIDForConversation(coordConv)
	snap, _ := mgr.GetSwarm(sid)
	verConv := snap.Members["ver-a"].ConversationID
	devConv := snap.Members["dev-a"].ConversationID

	// 1. nex_board_post: message->text and content->text.
	if res := call(coordConv, "nex_board_post", map[string]any{
		"message": "Hello via message alias",
		"silent":  true,
	}); res.IsError || !strings.Contains(res.Content[0].Text, "message->text") {
		t.Fatalf("expected message->text alias to succeed: %+v", res)
	}
	if res := call(coordConv, "nex_board_post", map[string]any{
		"content": "Hello via content alias",
		"silent":  true,
	}); res.IsError || !strings.Contains(res.Content[0].Text, "content->text") {
		t.Fatalf("expected content->text alias to succeed: %+v", res)
	}

	// 2. nex_task_create: required_witnesses->witnesses (single + batch tasks[]).
	if res := call(coordConv, "nex_task_create", map[string]any{
		"name":               "t_single_alias",
		"purpose":            "Single alias task",
		"required_witnesses": []string{"ver-a"},
	}); res.IsError {
		t.Fatalf("single task required_witnesses alias failed: %+v", res)
	}
	if res := call(coordConv, "nex_task_create", map[string]any{
		"tasks": []map[string]any{
			{"name": "t_batch_alias", "purpose": "Batch alias task", "required_witnesses": []string{"ver-a"}},
		},
	}); res.IsError {
		t.Fatalf("batch task required_witnesses alias failed: %+v", res)
	}
	snap, _ = mgr.GetSwarm(sid)
	if len(snap.Tasks["t_single_alias"].RequiredWitnesses) != 1 || snap.Tasks["t_single_alias"].RequiredWitnesses[0] != "ver-a" {
		t.Fatalf("single task witnesses not normalized: %+v", snap.Tasks["t_single_alias"].RequiredWitnesses)
	}
	if len(snap.Tasks["t_batch_alias"].RequiredWitnesses) != 1 || snap.Tasks["t_batch_alias"].RequiredWitnesses[0] != "ver-a" {
		t.Fatalf("batch task witnesses not normalized: %+v", snap.Tasks["t_batch_alias"].RequiredWitnesses)
	}

	// Claim both tasks.
	if res := call(devConv, "nex_task_claim", map[string]any{"task_name": "t_single_alias"}); res.IsError {
		t.Fatalf("claim t_single_alias failed: %+v", res)
	}
	if res := call(devConv, "nex_task_claim", map[string]any{"task_name": "t_batch_alias"}); res.IsError {
		t.Fatalf("claim t_batch_alias failed: %+v", res)
	}

	// 3. nex_work_report: output->content and artifact->content.
	if res := call(devConv, "nex_work_report", map[string]any{
		"task_name": "t_single_alias",
		"output":    "Deliverable via output alias",
		"summary":   "output alias",
	}); res.IsError || !strings.Contains(res.Content[0].Text, "output->content") {
		t.Fatalf("work_report output alias failed: %+v", res)
	}
	if res := call(devConv, "nex_work_report", map[string]any{
		"task_name": "t_batch_alias",
		"artifact":  "Deliverable via artifact alias",
		"summary":   "artifact alias",
	}); res.IsError || !strings.Contains(res.Content[0].Text, "artifact->content") {
		t.Fatalf("work_report artifact alias failed: %+v", res)
	}

	// 4. nex_witness_review: rationale->assessment, verdict: "reject"->dissent=true (single) and inside reviews[].
	if res := call(verConv, "nex_witness_review", map[string]any{
		"task_name": "t_single_alias",
		"verdict":   "reject",
		"rationale": "Blocking defect detected via alias",
	}); res.IsError || !strings.Contains(res.Content[0].Text, "DISSENTED") {
		t.Fatalf("expected verdict:reject to set dissent=true: %+v", res)
	}
	if res := call(verConv, "nex_witness_review", map[string]any{
		"reviews": []map[string]any{
			{"task_name": "t_batch_alias", "verdict": "dissent", "rationale": "Batch blocking dissent"},
		},
	}); res.IsError || !strings.Contains(res.Content[0].Text, "DISSENTED") {
		t.Fatalf("expected batch verdict:dissent to set dissent=true: %+v", res)
	}

	// 5. nex_task_resolve: rationale->reason (single + batch tasks[]).
	if res := call(coordConv, "nex_task_resolve", map[string]any{
		"task_name": "t_single_alias",
		"outcome":   "reject",
		"rationale": "Rejected via rationale alias",
	}); res.IsError || !strings.Contains(res.Content[0].Text, "rationale->reason") {
		t.Fatalf("single resolve rationale alias failed: %+v", res)
	}
	if res := call(coordConv, "nex_task_resolve", map[string]any{
		"tasks": []map[string]any{
			{"task_name": "t_batch_alias", "outcome": "reject", "rationale": "Batch rejected via rationale alias"},
		},
	}); res.IsError || !strings.Contains(res.Content[0].Text, "rationale->reason") {
		t.Fatalf("batch resolve rationale alias failed: %+v", res)
	}

	// 6. nex_accord_vote: single open Accord auto-inference + choice/option/veto_option/accord_id aliases.
	if res := call(coordConv, "nex_accord_open", map[string]any{
		"gate_id":      "only_open_gate",
		"purpose":      "Decide architecture",
		"voters":       []string{"ver-a", "dev-a"},
		"allow_veto":   true,
		"auto_resolve": false,
		"options": []map[string]any{
			{"id": "opt_a", "title": "Option A"},
			{"id": "opt_b", "title": "Option B"},
		},
	}); res.IsError {
		t.Fatalf("open accord failed: %+v", res)
	}

	// Omit gate_id completely -> auto-infer sole open Accord, use choice->option_id!
	if res := call(verConv, "nex_accord_vote", map[string]any{
		"choice":    "opt_a",
		"rationale": "Voting with omitted gate_id and choice alias",
	}); res.IsError || !strings.Contains(res.Content[0].Text, "inferred sole open Accord") {
		t.Fatalf("expected auto-inferred gate_id + choice alias to succeed: %+v", res)
	}

	// Open a SECOND Accord -> omitting gate_id must now error clearly listing both open gates!
	if res := call(coordConv, "nex_accord_open", map[string]any{
		"gate_id":      "second_open_gate",
		"purpose":      "Second decision",
		"voters":       []string{"ver-a", "dev-a"},
		"auto_resolve": false,
		"options": []map[string]any{
			{"id": "yes", "title": "Yes"},
		},
	}); res.IsError {
		t.Fatalf("open second accord failed: %+v", res)
	}
	if res := call(devConv, "nex_accord_vote", map[string]any{
		"option":    "opt_a",
		"rationale": "Ambiguous without gate_id",
	}); !res.IsError || !strings.Contains(res.Content[0].Text, "multiple Accords are open") {
		t.Fatalf("expected multiple open accords error, got: %+v", res)
	}

	// Explicitly pass accord_id + option + veto_option aliases -> succeeds!
	if res := call(devConv, "nex_accord_vote", map[string]any{
		"accord_id":   "only_open_gate",
		"option":      "opt_a",
		"veto_option": "opt_b",
		"rationale":   "Voting via accord_id + option + veto_option aliases",
	}); res.IsError || !strings.Contains(res.Content[0].Text, "accord_id->gate_id") {
		t.Fatalf("expected accord_id/option/veto_option aliases to succeed: %+v", res)
	}
}

func TestWave1Dispatch_SpawnClaimReportArtifactReviewResolveWaitManageStatus(t *testing.T) {
	dir := t.TempDir()
	brainDir := filepath.Join(dir, "brain")
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	mgr.SetBrainDirForTests(brainDir)

	token := "wave1-dispatch-token"
	exec := &Executor{Swarms: mgr, Token: token}
	call := newSignedHelper(t, exec, token)

	coordConv := "conv-w1-coord"
	if res := call(coordConv, "nex_swarm_init", map[string]any{
		"title":        "Wave 1 Full Dispatch",
		"goal_purpose": "Verify all Wave 1 MCP tools end-to-end",
	}); res.IsError {
		t.Fatalf("init failed: %+v", res)
	}
	sid, _ := mgr.SwarmIDForConversation(coordConv)

	// Batch create tasks (including custom deterministic output slot "report").
	if res := call(coordConv, "nex_task_create", map[string]any{
		"tasks": []map[string]any{
			{"name": "lane_1", "purpose": "First lane", "outputs": []string{"report"}, "witnesses": []string{"ver-1"}},
			{"name": "lane_2", "purpose": "Second lane", "witnesses": []string{"ver-1"}},
			{"name": "lane_3", "purpose": "Third lane", "witnesses": []string{"ver-1"}},
			{"name": "other_1", "purpose": "Other prefix lane", "witnesses": []string{"ver-1"}},
		},
	}); res.IsError {
		t.Fatalf("batch task create failed: %+v", res)
	}

	// Heterogeneous spawn: verifier (default start_parked=true) + worker with per-member permission_policy.
	mixRes := call(coordConv, "nex_worker_spawn", map[string]any{
		"witness_pool": []string{"ver-1"},
		"members": []map[string]any{
			{"name": "ver-1", "role": "verifier", "brief": "Verify lanes"},
			{"name": "dev-1", "role": "worker", "permission_policy": "bounded_research", "brief": "Execute lanes"},
			{"name": "dev-2", "role": "worker", "brief": "Secondary worker"},
		},
	})
	if mixRes.IsError {
		t.Fatalf("mixed spawn failed: %+v", mixRes)
	}
	snap, _ := mgr.GetSwarm(sid)
	if !snap.Members["ver-1"].StartParked || snap.Members["ver-1"].State != swarm.MemberStateWaiting {
		t.Fatalf("expected ver-1 start_parked waiting, got %+v", snap.Members["ver-1"])
	}
	if snap.Members["dev-1"].PermissionPolicy != "bounded_research" {
		t.Fatalf("expected dev-1 permission_policy=bounded_research, got %q", snap.Members["dev-1"].PermissionPolicy)
	}
	verConv := snap.Members["ver-1"].ConversationID
	dev1Conv := snap.Members["dev-1"].ConversationID
	dev2Conv := snap.Members["dev-2"].ConversationID

	// Partial error preservation on mixed spawn (1 valid new member + 1 duplicate name).
	partRes := call(coordConv, "nex_worker_spawn", map[string]any{
		"members": []map[string]any{
			{"name": "dev-3", "role": "worker", "brief": "Valid new worker"},
			{"name": "dev-1", "role": "worker", "brief": "Duplicate should fail"},
		},
	})
	if !partRes.IsError {
		t.Fatalf("expected partial batch spawn error, got success: %+v", partRes)
	}
	partSC, ok := partRes.StructuredContent.(map[string]any)
	if !ok || partSC["partial"] != true || partSC["count"] != 1 {
		t.Fatalf("expected partial StructuredContent preserving 1 spawned member, got %+v", partRes.StructuredContent)
	}

	// Work-stealing claim with task_prefix="lane_".
	claim1 := call(dev1Conv, "nex_task_claim", map[string]any{
		"next_ready":  true,
		"task_prefix": "lane_",
	})
	if claim1.IsError {
		t.Fatalf("claim next_ready failed: %+v", claim1)
	}
	claim1Res, ok := claim1.StructuredContent.(*swarm.ClaimTaskResult)
	if !ok || !claim1Res.Claimed || claim1Res.Task == nil || claim1Res.Task.Name != "lane_1" {
		t.Fatalf("expected lane_1 claimed via work-stealing, got %+v", claim1.StructuredContent)
	}

	// Advisory active-lease park via nex_wait: dev-1 holds active lease lane_1 and has no blocking pending work -> parked=true, has_blocking=false!
	advWait := call(dev1Conv, "nex_wait", map[string]any{"wake_mode": "mentions"})
	if advWait.IsError {
		t.Fatalf("advisory nex_wait failed: %+v", advWait)
	}
	advSC := advWait.StructuredContent.(map[string]any)
	if advSC["parked"] != true || advSC["has_blocking"] != false || !strings.Contains(advWait.Content[0].Text, "advisory active lease") {
		t.Fatalf("expected advisory active-lease park, got sc=%+v text=%s", advSC, advWait.Content[0].Text)
	}

	// Batch claim other_1 for dev-2.
	batchClaim := call(coordConv, "nex_task_claim", map[string]any{
		"claims": []map[string]any{
			{"task_name": "other_1", "assignee": "dev-2", "witnesses": []string{"ver-1"}},
		},
	})
	if batchClaim.IsError {
		t.Fatalf("batch claim failed: %+v", batchClaim)
	}

	// Work report on lane_1 (explicit slot="report") + compound claim_next_ready(task_prefix="lane_") -> claims lane_2 and surfaces ready_tasks!
	report1 := call(dev1Conv, "nex_work_report", map[string]any{
		"task_name":        "lane_1",
		"slot":             "report",
		"content":          "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ-lane1-artifact",
		"summary":          "Completed lane_1",
		"claim_next_ready": true,
		"task_prefix":      "lane_",
	})
	if report1.IsError {
		t.Fatalf("compound work_report(claim_next_ready) failed: %+v", report1)
	}
	r1SC := report1.StructuredContent.(map[string]any)
	nextClaim := r1SC["next_claim"].(*swarm.ClaimTaskResult)
	if !nextClaim.Claimed || nextClaim.Task.Name != "lane_2" {
		t.Fatalf("expected compound claim_next_ready to claim lane_2, got %+v", nextClaim)
	}
	if !strings.Contains(report1.Content[0].Text, "Remaining ready_tasks") {
		t.Fatalf("expected ready_tasks summary in work_report output:\n%s", report1.Content[0].Text)
	}

	// Report lane_2 with compound claim_next_ready -> lane_3, then report lane_3 with compound park=true!
	if res := call(dev1Conv, "nex_work_report", map[string]any{
		"task_name":        "lane_2",
		"content":          "lane2-content-body",
		"summary":          "Completed lane_2",
		"claim_next_ready": true,
		"task_prefix":      "lane_",
	}); res.IsError {
		t.Fatalf("lane_2 report failed: %+v", res)
	}
	report3 := call(dev1Conv, "nex_work_report", map[string]any{
		"task_name": "lane_3",
		"content":   "lane3-content-body",
		"summary":   "Completed lane_3",
		"park":      true,
		"wake_mode": "mentions",
	})
	if report3.IsError {
		t.Fatalf("lane_3 compound park report failed: %+v", report3)
	}
	r3SC := report3.StructuredContent.(map[string]any)
	if r3SC["parked"] != true || r3SC["has_blocking"] != false {
		t.Fatalf("expected compound park=true on work_report, got %+v", r3SC)
	}

	// Work-stealing on empty prefix returns queue_empty=true cleanly.
	emptyClaim := call(dev1Conv, "nex_task_claim", map[string]any{
		"next_ready":  true,
		"task_prefix": "lane_",
	})
	if emptyClaim.IsError || !strings.Contains(emptyClaim.Content[0].Text, "queue_empty=true") {
		t.Fatalf("expected queue_empty=true, got %+v", emptyClaim)
	}

	// nex_wait REFUSAL for ver-1: ver-1 has 3 pending witness reviews -> parked=false, has_blocking=true!
	refusedWait := call(verConv, "nex_wait", map[string]any{"wake_mode": "mentions"})
	if refusedWait.IsError {
		t.Fatalf("nex_wait refusal should return non-error CallResult with parked=false, got error: %+v", refusedWait)
	}
	refSC := refusedWait.StructuredContent.(map[string]any)
	if refSC["parked"] != false || refSC["has_blocking"] != true || !strings.Contains(refusedWait.Content[0].Text, "Refused to park") {
		t.Fatalf("expected refusal with parked=false has_blocking=true, got sc=%+v text=%s", refSC, refusedWait.Content[0].Text)
	}

	// nex_artifact_read: deterministic slot, 12-char hex prefix, offset/max_bytes, batch task_names[] + digests[].
	art1 := call(verConv, "nex_artifact_read", map[string]any{
		"task_name": "lane_1",
		"slot":      "report",
		"offset":    10,
		"max_bytes": 10,
	})
	if art1.IsError {
		t.Fatalf("artifact_read with slot+offset+max_bytes failed: %+v", art1)
	}
	art1SC := art1.StructuredContent.(map[string]any)
	if art1SC["content"] != "ABCDEFGHIJ" || art1SC["truncated"] != true || art1SC["slot"] != "report" {
		t.Fatalf("unexpected sliced artifact read: %+v", art1SC)
	}
	fullDig := art1SC["digest"].(string)
	prefix12 := fullDig[:12]

	artPrefix := call(verConv, "nex_artifact_read", map[string]any{
		"digest": prefix12,
	})
	if artPrefix.IsError {
		t.Fatalf("12-char prefix artifact read failed: %+v", artPrefix)
	}
	if artPrefix.StructuredContent.(map[string]any)["digest"] != fullDig {
		t.Fatalf("prefix did not resolve to full digest %s: %+v", fullDig, artPrefix.StructuredContent)
	}

	artBatch := call(verConv, "nex_artifact_read", map[string]any{
		"task_names": []string{"lane_2", "lane_3"},
		"digests":    []string{prefix12},
		"max_bytes":  8,
	})
	if artBatch.IsError {
		t.Fatalf("batch artifact read failed: %+v", artBatch)
	}
	artBatchSC := artBatch.StructuredContent.(map[string]any)
	items := artBatchSC["artifacts"].([]ArtifactReadItem)
	if len(items) != 3 || items[0].Content != "lane2-co" || items[1].Content != "lane3-co" || items[2].Content != "01234567" {
		t.Fatalf("unexpected batch artifacts: %+v", items)
	}

	// Board read include_preview on work_reported cards.
	prevBoard := call(verConv, "nex_board_read", map[string]any{
		"actions":         []string{"work_reported"},
		"include_preview": 16,
		"format":          "full",
	})
	if prevBoard.IsError || !strings.Contains(prevBoard.Content[0].Text, "preview:") {
		t.Fatalf("expected artifact preview on board read, got: %+v", prevBoard)
	}

	// Batch witness review + compound park=true (all 3 reported tasks reviewed -> ver-1 parks cleanly!).
	batchRev := call(verConv, "nex_witness_review", map[string]any{
		"reviews": []map[string]any{
			{"task_name": "lane_1", "dissent": false, "assessment": "lane_1 verified"},
			{"task_name": "lane_2", "dissent": false, "assessment": "lane_2 verified"},
			{"task_name": "lane_3", "dissent": true, "assessment": "lane_3 needs revision"},
		},
		"park":      true,
		"wake_mode": "mentions",
	})
	if batchRev.IsError {
		t.Fatalf("batch witness review + park failed: %+v", batchRev)
	}
	brSC := batchRev.StructuredContent.(map[string]any)
	if brSC["parked"] != true || brSC["has_blocking"] != false {
		t.Fatalf("expected ver-1 to park cleanly after reviewing all 3 tasks, got %+v", brSC)
	}

	// nex_task_resolve: accept_all_reviewed accepts lane_1 & lane_2 (skips lane_3 with blocking dissent).
	accAll := call(coordConv, "nex_task_resolve", map[string]any{
		"accept_all_reviewed": true,
		"reason":              "Batch accept clean reviews",
	})
	if accAll.IsError {
		t.Fatalf("accept_all_reviewed failed: %+v", accAll)
	}
	accRes := accAll.StructuredContent.(*swarm.ResolveBatchResult)
	if len(accRes.Resolved) != 2 {
		t.Fatalf("expected 2 clean tasks accepted (lane_1, lane_2), got %d: %+v", len(accRes.Resolved), accRes)
	}

	// Reject lane_3 with auto_reclaim=true and reassign_to="dev-2".
	rejRes := call(coordConv, "nex_task_resolve", map[string]any{
		"task_name":    "lane_3",
		"outcome":      "reject",
		"reason":       "Address witness dissent",
		"auto_reclaim": true,
		"reassign_to":  "dev-2",
	})
	if rejRes.IsError {
		t.Fatalf("reject with auto_reclaim failed: %+v", rejRes)
	}
	rejRec := rejRes.StructuredContent.(*swarm.TaskRecord)
	if rejRec.Status != swarm.TaskStatusActive || rejRec.Generation != 2 || rejRec.Assignee != "dev-2" {
		t.Fatalf("expected lane_3 active gen=2 assigned to dev-2, got %+v", rejRec)
	}

	// nex_board_post with notify=[...].
	if res := call(coordConv, "nex_board_post", map[string]any{
		"text":   "Heads up on lane_3",
		"notify": []string{"dev-2"},
	}); res.IsError || !strings.Contains(res.Content[0].Text, "notify=@dev-2") {
		t.Fatalf("board post with notify failed: %+v", res)
	}

	// nex_swarm_status includes DiscoverSwarmGoal discovery telemetry.
	statusRes := call(coordConv, "nex_swarm_status", map[string]any{})
	if statusRes.IsError {
		t.Fatalf("swarm_status failed: %+v", statusRes)
	}
	stSC := statusRes.StructuredContent.(map[string]any)
	if disc, ok := stSC["discovery"].(*swarm.SwarmGoalDiscovery); !ok || disc == nil || len(disc.Tasks) == 0 {
		t.Fatalf("expected DiscoverSwarmGoal telemetry in nex_swarm_status, got %+v", stSC["discovery"])
	}

	// Create fake transcript for dev-2 so batch kill surfaces archived_transcript!
	txDir := filepath.Join(brainDir, dev2Conv, ".system_generated", "logs")
	if err := os.MkdirAll(txDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(txDir, "transcript.jsonl"), []byte(`{"step":1}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Batch kill workers via kill_role="worker", surfacing archived_transcript.
	killRes := call(coordConv, "nex_worker_manage", map[string]any{
		"action":    "kill",
		"kill_role": "worker",
	})
	if killRes.IsError {
		t.Fatalf("batch kill_role failed: %+v", killRes)
	}
	if !strings.Contains(killRes.Content[0].Text, "archived_transcript:") {
		t.Fatalf("expected archived_transcript path surfaced in kill text:\n%s", killRes.Content[0].Text)
	}

	// Finish with kill_members=true and force=true kills remaining ver-1 and closes swarm while lane_3/other_1 remain active.
	finRes := call(coordConv, "nex_worker_manage", map[string]any{
		"action":       "finish",
		"status":       "completed",
		"kill_members": true,
		"force":        true,
	})
	if finRes.IsError {
		t.Fatalf("finish with kill_members failed: %+v", finRes)
	}
	finSnap := finRes.StructuredContent.(*swarm.SwarmSnapshot)
	if finSnap.Status != swarm.SwarmStatusCompleted || finSnap.Members["ver-1"].State != swarm.MemberStateKilled {
		t.Fatalf("expected swarm completed and ver-1 killed, got status=%s ver-1=%s", finSnap.Status, finSnap.Members["ver-1"].State)
	}
}

func TestWave1Dispatch_AccordPhase4AndAttest(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	token := "accord-p4-token"
	exec := &Executor{Swarms: mgr, Token: token}
	call := newSignedHelper(t, exec, token)

	coordConv := "conv-p4-coord"
	if res := call(coordConv, "nex_swarm_init", map[string]any{
		"title":        "Phase 4 Accord Swarm",
		"goal_purpose": "Verify full Phase 4 Accord guards, bindings, roles, proposals, and deferred attest",
	}); res.IsError {
		t.Fatalf("init failed: %+v", res)
	}
	sid, _ := mgr.SwarmIDForConversation(coordConv)

	// Spawn 3 voters (2 verifiers + 1 worker) and declare a task for deferred evidence attestation.
	if res := call(coordConv, "nex_worker_spawn", map[string]any{
		"members": []map[string]any{
			{"name": "sec-ver", "role": "verifier", "brief": "Security reviewer"},
			{"name": "arch-ver", "role": "verifier", "brief": "Architecture reviewer"},
			{"name": "impl-dev", "role": "worker", "brief": "Implementation worker"},
		},
	}); res.IsError {
		t.Fatalf("spawn failed: %+v", res)
	}
	snap, _ := mgr.GetSwarm(sid)
	secConv := snap.Members["sec-ver"].ConversationID
	archConv := snap.Members["arch-ver"].ConversationID
	devConv := snap.Members["impl-dev"].ConversationID

	if res := call(coordConv, "nex_task_create", map[string]any{
		"name":      "ev_audit",
		"purpose":   "Produce security audit evidence",
		"witnesses": []string{"sec-ver"},
	}); res.IsError {
		t.Fatalf("create ev_audit failed: %+v", res)
	}

	// Open a public Accord with deferred evidence_tasks, voter_roles, mandatory_roles,
	// require_proposal_close, min_proposals, veto_overridable, override_weight, option_guards (all_of + any_of),
	// option_bindings (disposition), and min_approval_margin_weight!
	openRes := call(coordConv, "nex_accord_open", map[string]any{
		"gate_id":                    "ship_gate",
		"purpose":                    "Decide release readiness",
		"privacy":                    "public",
		"allow_proposals":            true,
		"require_proposal_close":     true,
		"min_proposals":              1,
		"allow_veto":                 true,
		"veto_overridable":           true,
		"override_weight":            3,
		"veto_allowed_roles":         []string{"security"},
		"veto_require_evidence":      false,
		"max_vetoes_per_actor":       1,
		"auto_resolve":               true,
		"voters":                     []string{"sec-ver", "arch-ver", "impl-dev"},
		"weights":                    map[string]int{"sec-ver": 2, "arch-ver": 1, "impl-dev": 1},
		"voter_roles":                map[string][]string{"sec-ver": {"security"}, "arch-ver": {"architecture"}, "impl-dev": {"engineering"}},
		"mandatory_roles":            []map[string]any{{"role": "security", "min_approvals": 1}},
		"evidence_tasks":             []string{"ev_audit"},
		"quorum":                     2,
		"min_participation_weight":   3,
		"min_approval_count":         2,
		"min_approval_weight":        2,
		"min_approval_margin_weight": 1,
		"options": []map[string]any{
			{
				"id":                    "ship",
				"title":                 "Ship to prod",
				"disposition":           "continue",
				"extra_mandatory_roles": []string{"architecture"},
			},
		},
		"option_guards": map[string]any{
			"ship": map[string]any{
				"all_of": []map[string]any{
					{"evidence_id": "ev_audit", "op": "attested"},
					{"evidence_id": "ev_audit", "op": "outcome_in", "outcomes": []string{"accepted"}},
					{"evidence_id": "ev_audit", "op": "no_witness_dissent"},
				},
				"any_of": []map[string]any{
					{"evidence_id": "ev_audit", "op": "min_generation", "min_generation": 1},
				},
			},
		},
		"option_bindings": map[string]any{
			"ship": map[string]any{
				"kind":        "disposition",
				"disposition": "continue",
			},
		},
	})
	if openRes.IsError {
		t.Fatalf("Phase 4 nex_accord_open failed: %+v", openRes)
	}

	// Propose a second option with custom guard, binding, and extra_mandatory_roles.
	propRes := call(archConv, "nex_accord_propose", map[string]any{
		"gate_id": "ship_gate",
		"id":      "hold_fix",
		"title":   "Hold and remediate",
		"guard": map[string]any{
			"any_of": []map[string]any{
				{"evidence_id": "ev_audit", "op": "attested"},
				{"evidence_id": "ev_audit", "op": "not_attested"},
			},
		},
		"binding": map[string]any{
			"kind":        "disposition",
			"disposition": "remediate",
		},
		"extra_mandatory_roles": []string{"security"},
	})
	if propRes.IsError {
		t.Fatalf("nex_accord_propose failed: %+v", propRes)
	}

	// Close proposal window via nex_accord_propose(close_proposals=true).
	closePropRes := call(coordConv, "nex_accord_propose", map[string]any{
		"gate_id":         "ship_gate",
		"close_proposals": true,
		"reason":          "Proposal window complete",
	})
	if closePropRes.IsError {
		t.Fatalf("close_proposals failed: %+v", closePropRes)
	}

	// Complete & accept ev_audit, then test explicit nex_accord_attest (also verify auto-attest or explicit attest).
	if res := call(devConv, "nex_task_claim", map[string]any{"task_name": "ev_audit"}); res.IsError {
		t.Fatalf("claim ev_audit failed: %+v", res)
	}
	if res := call(devConv, "nex_work_report", map[string]any{
		"task_name": "ev_audit",
		"content":   "All security checks passed",
		"summary":   "Audit clean",
	}); res.IsError {
		t.Fatalf("report ev_audit failed: %+v", res)
	}
	if res := call(secConv, "nex_witness_review", map[string]any{
		"task_name":  "ev_audit",
		"dissent":    false,
		"assessment": "Verified security audit",
	}); res.IsError {
		t.Fatalf("review ev_audit failed: %+v", res)
	}
	if res := call(coordConv, "nex_task_resolve", map[string]any{
		"task_name": "ev_audit",
		"outcome":   "accept",
		"reason":    "Audit accepted",
	}); res.IsError {
		t.Fatalf("resolve ev_audit failed: %+v", res)
	}

	// Call nex_accord_attest (idempotent if already auto-attested on resolve, or attests cleanly if pending).
	attRes := call(coordConv, "nex_accord_attest", map[string]any{
		"gate_id":   "ship_gate",
		"task_name": "ev_audit",
	})
	if attRes.IsError {
		t.Fatalf("nex_accord_attest failed: %+v", attRes)
	}

	// Cast ballots with compound park=true on voters; auto_resolve decides "ship"!
	v1 := call(secConv, "nex_accord_vote", map[string]any{
		"gate_id":   "ship_gate",
		"option_id": "ship",
		"rationale": "Security approves ship",
		"park":      true,
	})
	if v1.IsError {
		t.Fatalf("sec-ver vote+park failed: %+v", v1)
	}
	if v1.StructuredContent.(map[string]any)["parked"] != true {
		t.Fatalf("expected sec-ver parked after vote+park: %+v", v1.StructuredContent)
	}
	if res := call(archConv, "nex_accord_vote", map[string]any{
		"gate_id":   "ship_gate",
		"option_id": "ship",
		"rationale": "Architecture approves ship",
		"park":      true,
	}); res.IsError {
		t.Fatalf("arch-ver vote+park failed: %+v", res)
	}
	v3 := call(devConv, "nex_accord_vote", map[string]any{
		"gate_id":   "ship_gate",
		"option_id": "ship",
		"rationale": "Engineering approves ship",
	})
	if v3.IsError {
		t.Fatalf("impl-dev vote failed: %+v", v3)
	}
	accRec := v3.StructuredContent.(*swarm.AccordRecord)
	if accRec.Phase != nex.AccordPhaseDecided || accRec.Outcome == nil || accRec.Outcome.WinningOptionID != "ship" {
		t.Fatalf("expected ship_gate decided -> ship, got phase=%s outcome=%+v", accRec.Phase, accRec.Outcome)
	}
}

func TestToolDefinitions_PromptAndSkillContract(t *testing.T) {
	defs := ToolDefinitions()
	toolProps := make(map[string]map[string]bool, len(defs))

	// 1. Self-consistency check on every ToolDefinition.
	for _, d := range defs {
		if strings.TrimSpace(d.Name) == "" {
			t.Fatal("empty tool name in ToolDefinitions")
		}
		if strings.TrimSpace(d.Description) == "" {
			t.Fatalf("tool %q has empty description", d.Name)
		}
		if d.InputSchema["type"] != "object" {
			t.Fatalf("tool %q inputSchema.type = %v, want object", d.Name, d.InputSchema["type"])
		}
		rawProps, ok := d.InputSchema["properties"].(map[string]any)
		if !ok {
			t.Fatalf("tool %q missing properties map", d.Name)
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
					t.Fatalf("tool %q required key %q does not exist in properties", d.Name, rk)
				}
			}
		}
	}

	// 2. Scan skills/nectere/SKILL.md, agents/*/agent.md, and pipelines/nexum_swarm_sealed_accord.yaml
	// for every nex_<tool>(param=...) reference and assert 100% alignment with ToolDefinitions().
	var docFiles []string
	docFiles = append(docFiles, filepath.Join("..", "..", "skills", "nectere", "SKILL.md"))
	docFiles = append(docFiles, filepath.Join("..", "..", "pipelines", "nexum_swarm_sealed_accord.yaml"))
	agentFiles, err := filepath.Glob(filepath.Join("..", "..", "agents", "*", "agent.md"))
	if err != nil {
		t.Fatalf("glob agents/*/agent.md: %v", err)
	}
	if len(agentFiles) == 0 {
		t.Fatal("expected at least one agents/*/agent.md file")
	}
	docFiles = append(docFiles, agentFiles...)

	callStartRe := regexp.MustCompile(`\b(nex_[a-z_]+)\(`)
	paramRe := regexp.MustCompile(`\b([a-z][a-z0-9_]*)\s*(?:=|:)`)

	totalCallsChecked := 0
	totalParamsChecked := 0

	for _, path := range docFiles {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		text := string(raw)
		matches := callStartRe.FindAllStringSubmatchIndex(text, -1)
		for _, loc := range matches {
			toolName := text[loc[2]:loc[3]]
			props, exists := toolProps[toolName]
			if !exists {
				t.Errorf("%s references unknown MCP tool %q not in ToolDefinitions()", path, toolName)
				continue
			}
			totalCallsChecked++

			// Extract balanced (...) argument list starting at loc[1]-1 (the '(').
			argBody, ok := extractBalancedParens(text, loc[1]-1)
			if !ok {
				continue
			}
			// Extract ONLY top-level segments outside [], {}, "", and '' so nested object keys
			// like tasks=[{name: ...}] or reviews=[{task_name: ...}] don't get confused with top-level params.
			topLevel := stripNestedContainersAndStrings(argBody)
			for _, pm := range paramRe.FindAllStringSubmatch(topLevel, -1) {
				param := pm[1]
				if !props[param] {
					t.Errorf("%s references %s(%s=...) but %q is NOT in ToolDefinitions()[%q].InputSchema.properties", path, toolName, param, param, toolName)
				} else {
					totalParamsChecked++
				}
			}
		}
	}

	if totalCallsChecked < 20 || totalParamsChecked < 30 {
		t.Fatalf("contract parser found unexpectedly few references (calls=%d, params=%d); check paths/regex", totalCallsChecked, totalParamsChecked)
	}
}

func extractBalancedParens(s string, openIdx int) (string, bool) {
	if openIdx < 0 || openIdx >= len(s) || s[openIdx] != '(' {
		return "", false
	}
	depth := 0
	inQuote := byte(0)
	for i := openIdx; i < len(s); i++ {
		c := s[i]
		if inQuote != 0 {
			if c == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if c == inQuote {
				inQuote = 0
			}
			continue
		}
		switch c {
		case '"', '\'':
			inQuote = c
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return s[openIdx+1 : i], true
			}
		}
	}
	return "", false
}

func stripNestedContainersAndStrings(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	braceDepth := 0
	bracketDepth := 0
	parenDepth := 0
	inQuote := byte(0)
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inQuote != 0 {
			if c == '\\' && i+1 < len(s) {
				i++
				continue
			}
			if c == inQuote {
				inQuote = 0
			}
			continue
		}
		switch c {
		case '"', '\'':
			inQuote = c
			b.WriteByte(' ')
		case '{':
			braceDepth++
			b.WriteByte(' ')
		case '}':
			if braceDepth > 0 {
				braceDepth--
			}
			b.WriteByte(' ')
		case '[':
			bracketDepth++
			b.WriteByte(' ')
		case ']':
			if bracketDepth > 0 {
				bracketDepth--
			}
			b.WriteByte(' ')
		case '(':
			parenDepth++
			b.WriteByte(' ')
		case ')':
			if parenDepth > 0 {
				parenDepth--
			}
			b.WriteByte(' ')
		default:
			if braceDepth == 0 && bracketDepth == 0 && parenDepth == 0 {
				b.WriteByte(c)
			}
		}
	}
	return b.String()
}

func TestMCPKeyNormalizationAndErgonomics(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	token := "ergo-token"
	exec := &Executor{Swarms: mgr, Token: token}
	call := newSignedHelper(t, exec, token)

	coordConv := "conv-ergo-coord"
	if res := call(coordConv, "nex_swarm_init", map[string]any{
		"Title":                  "Ergonomics Swarm",
		"GoalPurpose":            "Test PascalCase normalization, shorthand depends_on, sole-task inference, and count/model aliases",
		"AutoSettle":             true,
		"AutoEscalate":           true,
		"DefaultWitnessStrategy": "cross_family",
		"DefaultWitnessCount":    2,
	}); res.IsError {
		t.Fatalf("PascalCase init failed: %+v", res)
	}
	sid, _ := mgr.SwarmIDForConversation(coordConv)

	// Spawn 2 workers using `count` alias instead of `n`.
	if res := call(coordConv, "nex_worker_spawn", map[string]any{
		"name":  "fl",
		"role":  "worker",
		"model": "flash-lite",
		"count": 2,
		"brief": "Fast trivial workers",
	}); res.IsError || !strings.Contains(res.Content[0].Text, "Batch spawned **2**") {
		t.Fatalf("count alias batch spawn failed: %+v", res)
	}
	snap, _ := mgr.GetSwarm(sid)
	fl1Conv := snap.Members["fl-1"].ConversationID

	// Create tasks with shorthand string depends_on + CostTier PascalCase key.
	if res := call(coordConv, "nex_task_create", map[string]any{
		"tasks": []map[string]any{
			{"Name": "t0", "Purpose": "Root shard", "CostTier": "trivial"},
			{"Name": "t1", "Purpose": "Dependent shard", "CostTier": "standard", "DependsOn": []string{"t0"}},
		},
	}); res.IsError {
		t.Fatalf("shorthand depends_on + PascalCase create failed: %+v", res)
	}

	if res := call(coordConv, "nex_task_claim", map[string]any{
		"task_name": "t0",
		"assignee":  "fl-1",
	}); res.IsError {
		t.Fatalf("claim t0 failed: %+v", res)
	}

	// Reject malformed nex_wait carrying nested nex_work_report arguments (the fl-10 bug).
	if res := call(fl1Conv, "nex_wait", map[string]any{
		"ToolName":  "nex_work_report",
		"Arguments": `{"task_name":"t0","content":"hi"}`,
	}); !res.IsError || !strings.Contains(res.Content[0].Text, "wrong tool") {
		t.Fatalf("expected nex_wait to reject nested nex_work_report payload, got %+v", res)
	}

	// PascalCase keys + omitted task_name sole-active-task inference on nex_work_report (the fl-11 bug).
	if res := call(fl1Conv, "nex_work_report", map[string]any{
		"Content": "exact json output",
		"Summary": "done",
		"Park":    true,
	}); res.IsError || !strings.Contains(res.Content[0].Text, "Committed WorkReport on `t0`") {
		t.Fatalf("PascalCase + sole-active-task nex_work_report failed: %+v", res)
	}

	// action="model" alias on nex_worker_manage -> switch_model.
	if res := call(coordConv, "nex_worker_manage", map[string]any{
		"action": "model",
		"name":   "fl-2",
		"model":  "neon-xhigh",
	}); res.IsError || !strings.Contains(res.Content[0].Text, "Switched @fl-2") {
		t.Fatalf("action=model alias failed: %+v", res)
	}

	// Single-RPC multi-pool spawn via pools[] (verifiers first, then tiered workers).
	if res := call(coordConv, "nex_worker_spawn", map[string]any{
		"pools": []map[string]any{
			{"name": "vo", "role": "verifier", "model": "opus-low", "count": 2, "start_parked": true, "brief": "Anthropic reviewer"},
			{"name": "vg", "role": "verifier", "model": "flash-next", "count": 2, "start_parked": true, "brief": "Google reviewer"},
			{"name": "fn", "role": "worker", "model": "flash-next", "n": 2, "start_parked": true, "brief": "Standard workers"},
		},
	}); res.IsError || !strings.Contains(res.Content[0].Text, "Pool-spawned **6** members across 3 pools") {
		t.Fatalf("pools[] single-RPC spawn failed: %+v", res)
	}
}

type fakeModelsLS struct {
	lsclient.API
	models []lsclient.ModelInfo
}

func (f *fakeModelsLS) GetModels(context.Context) ([]lsclient.ModelInfo, error) {
	return f.models, nil
}

func TestModelsRoleTags_AndTaskCreateLiteAdvisory(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	ls := &fakeModelsLS{
		models: []lsclient.ModelInfo{
			{Label: "Gemini 3.5 Flash Lite (Highest)", ModelEnum: "MODEL_GEMINI_FLASH_LITE", QuotaPct: 92, AliasHints: []string{"flash-lite"}},
			{Label: "Gemini 4 Flash (Next)", ModelEnum: "MODEL_GEMINI_FLASH_NEXT", QuotaPct: 80, AliasHints: []string{"flash-next"}},
			{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_CUSTOM_TEST", QuotaPct: 75, AliasHints: []string{"hydrogen-medium"}},
			{Label: "Gemini 4 Hydrogen (XHigh)", ModelEnum: "MODEL_GEMINI_4_HYDROGEN_XHIGH", QuotaPct: 88, AliasHints: []string{"hydrogen-xhigh"}},
		},
	}

	token := "lite-advisory-token"
	exec := &Executor{Swarms: mgr, LS: ls, Token: token}
	call := newSignedHelper(t, exec, token)

	coordConv := "conv-lite-coord"
	if res := call(coordConv, "nex_swarm_init", map[string]any{
		"title":        "Lite Role & Advisory Test",
		"goal_purpose": "Verify ModelRoleTag and SuggestLiteCostTier advisories",
	}); res.IsError {
		t.Fatalf("init failed: %+v", res)
	}

	// 1. action=models emits ModelRoleTag annotations for primary lite and primary standard flash.
	modelsRes := call(coordConv, "nex_worker_manage", map[string]any{
		"action": "models",
	})
	if modelsRes.IsError {
		t.Fatalf("action=models failed: %+v", modelsRes)
	}
	modelsTxt := modelsRes.Content[0].Text
	for _, want := range []string{
		"[trivial · primary lite]",
		"[standard · primary flash]",
		"[standard]",
		"[complex/critical · call-metered flash trust]",
	} {
		if !strings.Contains(modelsTxt, want) {
			t.Fatalf("action=models output missing %q:\n%s", want, modelsTxt)
		}
	}

	// 2. Batch nex_task_create emits advisory suggested_lite_tasks and auto-populates CostTier="trivial" for untagged scout_*.
	batchRes := call(coordConv, "nex_task_create", map[string]any{
		"tasks": []map[string]any{
			{"name": "scout_repo", "purpose": "Scan repository layout"},
			{"name": "extract_tagged", "purpose": "Already tagged", "cost_tier": "trivial"},
			{"name": "impl_core", "purpose": "Implement core logic"},
		},
	})
	if batchRes.IsError {
		t.Fatalf("batch nex_task_create failed: %+v", batchRes)
	}
	batchTxt := batchRes.Content[0].Text
	if !strings.Contains(batchTxt, "scout_repo") || !strings.Contains(batchTxt, `cost_tier="trivial"`) || !strings.Contains(batchTxt, "flash-lite") {
		t.Fatalf("batch nex_task_create missing advisory for scout_repo:\n%s", batchTxt)
	}
	if strings.Contains(batchTxt, "extract_tagged") {
		t.Fatalf("batch nex_task_create should not suggest already-tagged task:\n%s", batchTxt)
	}
	scMap, ok := batchRes.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("expected map StructuredContent in batch mode, got %T", batchRes.StructuredContent)
	}
	sugg, ok := scMap["suggested_lite_tasks"].([]string)
	if !ok || len(sugg) != 1 || sugg[0] != "scout_repo" {
		t.Fatalf("expected suggested_lite_tasks=[scout_repo], got %#v", scMap["suggested_lite_tasks"])
	}
	recs, ok := scMap["tasks"].([]*swarm.TaskRecord)
	if !ok {
		t.Fatalf("expected tasks []*swarm.TaskRecord, got %T", scMap["tasks"])
	}
	for _, r := range recs {
		if r.Name == "scout_repo" && r.CostTier != swarm.CostTierTrivial {
			t.Fatalf("expected scout_repo CostTier auto-populated as %q, got %q", swarm.CostTierTrivial, r.CostTier)
		}
		if r.Name == "impl_core" && r.CostTier != "" {
			t.Fatalf("expected complex impl_core CostTier to remain empty, got %q", r.CostTier)
		}
	}

	// 3. Single-task nex_task_create emits advisory and auto-populates CostTier="trivial" while preserving StructuredContent shape.
	singleRes := call(coordConv, "nex_task_create", map[string]any{
		"name":    "inventory_files",
		"purpose": "List owned files",
	})
	if singleRes.IsError {
		t.Fatalf("single nex_task_create failed: %+v", singleRes)
	}
	if !strings.Contains(singleRes.Content[0].Text, `cost_tier="trivial"`) || !strings.Contains(singleRes.Content[0].Text, "flash-lite") {
		t.Fatalf("single nex_task_create missing advisory:\n%s", singleRes.Content[0].Text)
	}
	rec, ok := singleRes.StructuredContent.(*swarm.TaskRecord)
	if !ok {
		t.Fatalf("expected *swarm.TaskRecord StructuredContent in single mode, got %T", singleRes.StructuredContent)
	}
	if rec.CostTier != swarm.CostTierTrivial {
		t.Fatalf("expected single-task CostTier auto-populated as %q, got %q", swarm.CostTierTrivial, rec.CostTier)
	}
}

func TestMultiSwarmDispatchRouting(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	token := "multi-swarm-token"
	exec := &Executor{Swarms: mgr, Token: token}
	call := newSignedHelper(t, exec, token)

	rootCoord := "conv-ms-root-coord"
	initRoot := call(rootCoord, "nex_swarm_init", map[string]any{
		"title":           "Root Multi-Swarm",
		"goal_purpose":    "Verify ResolveTargetSwarm, nested child swarms, batch per-item swarm_id, and MarkWaitMulti",
		"auto_settle":     false,
		"path_lease_mode": "downgrade_to_read_on_report",
		"recursion_policy": map[string]any{
			"max_depth":               3,
			"max_children_per_node":   4,
			"allow_parallel_branches": true,
		},
		"tree_budget": map[string]any{
			"max_tokens": 500000,
		},
	})
	if initRoot.IsError {
		t.Fatalf("root init failed: %+v", initRoot)
	}
	rootSnap := initRoot.StructuredContent.(*swarm.SwarmSnapshot)
	rootID := rootSnap.SwarmID
	if rootSnap.Recursion == nil || rootSnap.Recursion.MaxDepth != 3 || rootSnap.Budget == nil || rootSnap.Budget.MaxTokens != 500000 {
		t.Fatalf("expected recursion_policy and tree_budget wired into root snapshot: rec=%+v budget=%+v", rootSnap.Recursion, rootSnap.Budget)
	}

	// Spawn 2 parked dual-family verifiers + 1 parent worker via pools[] with subscriptions[].
	if res := call(rootCoord, "nex_worker_spawn", map[string]any{
		"pools": []map[string]any{
			{"name": "ver-a", "role": "verifier", "n": 1, "start_parked": true, "brief": "Shared verifier A", "subscriptions": []string{"domain:core"}},
			{"name": "w-parent", "role": "worker", "n": 1, "brief": "Parent worker", "subscriptions": []string{"domain:core"}},
		},
	}); res.IsError {
		t.Fatalf("pool spawn failed: %+v", res)
	}
	rootSnap, _ = mgr.GetSwarm(rootID)
	parentWorkerConv := rootSnap.Members["w-parent"].ConversationID
	sharedVerConv := rootSnap.Members["ver-a"].ConversationID

	// Create parent task with owned_paths, read_paths, context_refs, and multi-slot outputs.
	if res := call(rootCoord, "nex_task_create", map[string]any{
		"tasks": []map[string]any{
			{
				"name":        "t_parent",
				"purpose":     "Parent delegated task",
				"owned_paths": []string{"pkg/sub/**"},
				"read_paths":  []string{"docs/spec.md"},
				"outputs":     []string{"output", "test_patch"},
				"witnesses":   []string{"ver-a"},
			},
			{
				"name":       "t_parent_ro",
				"purpose":    "Read-only sibling task",
				"read_only":  true,
				"read_paths": []string{"docs/spec.md"},
				"context_refs": []map[string]any{
					{"task_name": "t_parent", "slot": "output", "note": "advisory upstream context"},
				},
				"witnesses": []string{"ver-a"},
			},
		},
	}); res.IsError {
		t.Fatalf("create parent tasks failed: %+v", res)
	}
	if res := call(parentWorkerConv, "nex_task_claim", map[string]any{"task_name": "t_parent"}); res.IsError {
		t.Fatalf("claim t_parent failed: %+v", res)
	}

	// Parent worker sprouts nested child swarm S1 via nex_swarm_init.
	initChild := call(parentWorkerConv, "nex_swarm_init", map[string]any{
		"title":             "Child S1",
		"goal_purpose":      "Execute child subtasks under pkg/sub",
		"parent_swarm_id":   rootID,
		"parent_task_name":  "t_parent",
		"inherit_verifiers": true,
		"idle_ttl_seconds":  600,
		"ttl_seconds":       1800,
		"budget_share":      2500,
		"path_envelope":     []string{"pkg/sub/**"},
	})
	if initChild.IsError {
		t.Fatalf("child init failed: %+v", initChild)
	}
	childSnap := initChild.StructuredContent.(*swarm.SwarmSnapshot)
	childID := childSnap.SwarmID
	if childSnap.Lineage == nil || childSnap.Lineage.Depth != 1 || childSnap.Lineage.ParentSwarmID != rootID {
		t.Fatalf("expected child depth=1 parent=%s, got %+v", rootID, childSnap.Lineage)
	}

	// Dual-enrolled parentWorkerConv is worker in rootID and coordinator in childID:
	// Step 3 coordinator-only tool (nex_task_create) WITHOUT swarm_id routes deterministically to childID!
	// Omit explicit witnesses so inherit_verifiers=true lazily attaches ver-a from root's verifier pool on claim.
	if res := call(parentWorkerConv, "nex_task_create", map[string]any{
		"name":        "c1_impl",
		"purpose":     "Child implementation subtask",
		"owned_paths": []string{"pkg/sub/a.go"},
	}); res.IsError {
		t.Fatalf("Step 3 coordinator-only routing for nex_task_create failed: %+v", res)
	}
	if res := call(parentWorkerConv, "nex_task_create", map[string]any{
		"name":      "c2_ro",
		"purpose":   "Child read-only subtask",
		"read_only": true,
	}); res.IsError {
		t.Fatalf("create c2_ro failed: %+v", res)
	}
	if res := call(parentWorkerConv, "nex_worker_spawn", map[string]any{
		"name":  "cw-1",
		"role":  "worker",
		"brief": "Child worker",
	}); res.IsError {
		t.Fatalf("spawn cw-1 in child failed: %+v", res)
	}
	childSnap, _ = mgr.GetSwarm(childID)
	cw1Conv := childSnap.Members["cw-1"].ConversationID

	// Batch claim via claims[] with per-item swarm_id (lazily attaches inherited verifier ver-a).
	claimBatchRes := call(cw1Conv, "nex_task_claim", map[string]any{
		"claims": []map[string]any{
			{"swarm_id": childID, "task_name": "c1_impl"},
			{"swarm_id": childID, "task_name": "c2_ro"},
		},
	})
	if claimBatchRes.IsError {
		t.Fatalf("batch claims[] with swarm_id failed: %+v", claimBatchRes)
	}
	cbSC := claimBatchRes.StructuredContent.(*swarm.ClaimBatchResult)
	if len(cbSC.Claimed) != 2 || len(cbSC.Errors) > 0 {
		t.Fatalf("expected 2 claimed child tasks with 0 errors, got claimed=%d errors=%v", len(cbSC.Claimed), cbSC.Errors)
	}

	// Also verify parentWorkerConv cannot finish rootID (non-coordinator error surfaced verbatim).
	nonCoordFinish := call(parentWorkerConv, "nex_worker_manage", map[string]any{
		"action":   "finish",
		"swarm_id": rootID,
	})
	if !nonCoordFinish.IsError || !strings.Contains(nonCoordFinish.Content[0].Text, "only @coordinator") {
		t.Fatalf("expected coordinator-only finish error verbatim, got: %+v", nonCoordFinish)
	}

	// Report child subtasks so shared verifier ver-a gets lazily attached to childID too.
	if res := call(cw1Conv, "nex_work_report", map[string]any{
		"task_name": "c1_impl",
		"content":   "child c1 output bytes",
		"summary":   "c1 done",
	}); res.IsError {
		t.Fatalf("report c1_impl failed: %+v", res)
	}
	if res := call(cw1Conv, "nex_work_report", map[string]any{
		"task_name": "c2_ro",
		"content":   "child c2 output bytes",
		"summary":   "c2 done",
		"park":      true,
	}); res.IsError {
		t.Fatalf("report c2_ro+park failed: %+v", res)
	}

	// Verify dual-enrolled parentWorkerConv calling nex_wait(swarm_id="all") parks cleanly when child has no blocking work for parentWorkerConv?
	// Wait: parentWorkerConv is child coordinator and c1_impl/c2_ro are reported (not reviewed yet, so not PendingResolves). Let's test MarkWaitMulti via nex_wait!
	waitMulti := call(parentWorkerConv, "nex_wait", map[string]any{"swarm_id": "all"})
	if waitMulti.IsError {
		t.Fatalf("nex_wait(swarm_id=all) failed: %+v", waitMulti)
	}
	wmSC := waitMulti.StructuredContent.(map[string]any)
	if wmSC["parked"] != true {
		t.Fatalf("expected parentWorkerConv parked across parent+child, got %+v", wmSC)
	}
	// Check WakeModeEvents in child and WakeModeMentions in parent!
	rSnapAfterWait, _ := mgr.GetSwarm(rootID)
	cSnapAfterWait, _ := mgr.GetSwarm(childID)
	if rSnapAfterWait.Members["w-parent"].WakeMode != swarm.WakeModeMentions || cSnapAfterWait.Members[swarm.RoleCoordinator].WakeMode != swarm.WakeModeEvents {
		t.Fatalf("expected MarkWaitMulti parent=mentions child=events, got parent=%s child=%s",
			rSnapAfterWait.Members["w-parent"].WakeMode, cSnapAfterWait.Members[swarm.RoleCoordinator].WakeMode)
	}

	// Also submit t_parent_ro in rootID so shared verifier ver-a has pending reviews across BOTH rootID and childID!
	if res := call(rootCoord, "nex_worker_spawn", map[string]any{"name": "w-ro", "role": "worker", "brief": "RO worker", "task_name": "t_parent_ro"}); res.IsError {
		t.Fatalf("spawn w-ro failed: %+v", res)
	}
	rootSnap, _ = mgr.GetSwarm(rootID)
	if res := call(rootSnap.Members["w-ro"].ConversationID, "nex_work_report", map[string]any{
		"task_name": "t_parent_ro",
		"content":   "root ro output bytes",
		"summary":   "t_parent_ro done",
		"park":      true,
	}); res.IsError {
		t.Fatalf("report t_parent_ro+park failed: %+v", res)
	}

	// Shared verifier ver-a is now enrolled in BOTH rootID and childID.
	// 1) Ambiguous call without swarm_id and without task_name (e.g. nex_swarm_status) MUST fail closed!
	ambStatus := call(sharedVerConv, "nex_swarm_status", map[string]any{})
	if !ambStatus.IsError || !strings.Contains(ambStatus.Content[0].Text, "swarm_id") {
		t.Fatalf("expected ambiguous nex_swarm_status without swarm_id to fail, got: %+v", ambStatus)
	}
	// 2) Step 2: nex_artifact_read with unique task_name WITHOUT swarm_id resolves automatically!
	artStep2 := call(sharedVerConv, "nex_artifact_read", map[string]any{"task_name": "c1_impl"})
	if artStep2.IsError || artStep2.StructuredContent.(map[string]any)["content"] != "child c1 output bytes" {
		t.Fatalf("expected Step 2 task_name routing for nex_artifact_read, got: %+v", artStep2)
	}
	// 3) Batch nex_artifact_read with mixed per-item swarm_id in task_names[] & digests[]!
	c2Dig := artStep2.StructuredContent.(map[string]any)["digest"].(string)
	artBatch := call(sharedVerConv, "nex_artifact_read", map[string]any{
		"task_names": []map[string]any{
			{"task_name": "t_parent_ro", "swarm_id": rootID},
			{"task_name": "c2_ro", "swarm_id": childID},
		},
		"digests": []map[string]any{
			{"digest": c2Dig[:12], "swarm_id": childID},
		},
	})
	if artBatch.IsError {
		t.Fatalf("multi-swarm batch nex_artifact_read failed: %+v", artBatch)
	}
	artItems := artBatch.StructuredContent.(map[string]any)["artifacts"].([]ArtifactReadItem)
	if len(artItems) != 3 || artItems[0].Content != "root ro output bytes" || artItems[1].Content != "child c2 output bytes" || artItems[2].Content != "child c1 output bytes" {
		t.Fatalf("unexpected multi-swarm batch artifacts: %+v", artItems)
	}

	// 4) Batch nex_witness_review across rootID and childID with per-item swarm_id + compound park=true!
	// Also verify challenge_assessment wiring reaches the engine (rejected cleanly when no split verdict exists).
	chCheck := call(sharedVerConv, "nex_witness_review", map[string]any{
		"swarm_id":             rootID,
		"task_name":            "t_parent_ro",
		"dissent":              false,
		"assessment":           "Root RO verified",
		"challenge_assessment": "Calibrated check",
	})
	if !chCheck.IsError || !strings.Contains(chCheck.Content[0].Text, "split witness verdict") {
		t.Fatalf("expected challenge_assessment wired to engine split-verdict guard, got: %+v", chCheck)
	}

	revBatch := call(sharedVerConv, "nex_witness_review", map[string]any{
		"reviews": []map[string]any{
			{"swarm_id": rootID, "task_name": "t_parent_ro", "dissent": false, "assessment": "Root RO verified"},
			{"swarm_id": childID, "task_name": "c1_impl", "dissent": false, "assessment": "Child c1 verified"},
			{"swarm_id": childID, "task_name": "c2_ro", "dissent": false, "assessment": "Child c2 verified"},
		},
		"park": true,
	})
	if revBatch.IsError {
		t.Fatalf("multi-swarm batch nex_witness_review+park failed: %+v", revBatch)
	}
	rbSC := revBatch.StructuredContent.(map[string]any)
	if rbSC["parked"] != true || len(rbSC["errors"].([]string)) != 0 {
		t.Fatalf("expected shared verifier parked cleanly across both swarms with 0 errors, got: %+v", rbSC)
	}

	// Resolve child tasks and finish child via nex_worker_manage(action="finish", cascade=true), OR test prune on another branch!
	if res := call(parentWorkerConv, "nex_task_resolve", map[string]any{
		"swarm_id":            childID,
		"accept_all_reviewed": true,
		"reason":              "Child tasks verified",
	}); res.IsError {
		t.Fatalf("resolve child tasks failed: %+v", res)
	}

	// Parent worker calls nex_work_report on t_parent WITHOUT swarm_id (Step 3 worker-role routing!) + auto_finish_children=true!
	repParent := call(parentWorkerConv, "nex_work_report", map[string]any{
		"task_name":            "t_parent",
		"content":              "parent integrated output",
		"additional_slots":     map[string]string{"test_patch": "test diff content"},
		"summary":              "Parent complete with child rollup",
		"auto_finish_children": true,
	})
	if repParent.IsError {
		t.Fatalf("parent nex_work_report failed: %+v", repParent)
	}

	// Verify block_fast dissent label on t_parent ("DISSENTED (blocking)") by adding a block_fast task or setting block_fast.
	if res := call(rootCoord, "nex_task_create", map[string]any{
		"name":           "t_bf",
		"purpose":        "Test block_fast dissent label",
		"dissent_policy": "block_fast",
		"witnesses":      []string{"ver-a"},
	}); res.IsError {
		t.Fatalf("create t_bf failed: %+v", res)
	}
	if res := call(parentWorkerConv, "nex_task_claim", map[string]any{"swarm_id": rootID, "task_name": "t_bf"}); res.IsError {
		t.Fatalf("claim t_bf failed: %+v", res)
	}
	if res := call(parentWorkerConv, "nex_work_report", map[string]any{"swarm_id": rootID, "task_name": "t_bf", "content": "bf body", "summary": "bf"}); res.IsError {
		t.Fatalf("report t_bf failed: %+v", res)
	}
	bfRev := call(sharedVerConv, "nex_witness_review", map[string]any{
		"swarm_id":   rootID,
		"task_name":  "t_bf",
		"dissent":    true,
		"assessment": "Blocking defect under block_fast",
	})
	if bfRev.IsError || !strings.Contains(bfRev.Content[0].Text, "DISSENTED (blocking)") {
		t.Fatalf("expected block_fast dissent to label DISSENTED (blocking), got: %+v", bfRev)
	}

	// Test prune action on a second child swarm sprouted from t_bf (after reclaiming or new task).
	if res := call(rootCoord, "nex_task_create", map[string]any{
		"name":        "t_branch",
		"purpose":     "Branch to prune",
		"owned_paths": []string{"pkg/branch/**"},
		"witnesses":   []string{"ver-a"},
	}); res.IsError {
		t.Fatalf("create t_branch failed: %+v", res)
	}
	if res := call(parentWorkerConv, "nex_task_claim", map[string]any{"swarm_id": rootID, "task_name": "t_branch"}); res.IsError {
		t.Fatalf("claim t_branch failed: %+v", res)
	}
	child2 := call(parentWorkerConv, "nex_swarm_init", map[string]any{
		"title":            "Child S2 Prune",
		"goal_purpose":     "Prune test branch",
		"parent_swarm_id":  rootID,
		"parent_task_name": "t_branch",
	})
	if child2.IsError {
		t.Fatalf("child2 init failed: %+v", child2)
	}
	child2ID := child2.StructuredContent.(*swarm.SwarmSnapshot).SwarmID
	pruneRes := call(rootCoord, "nex_worker_manage", map[string]any{
		"action":       "prune",
		"swarm_id":     child2ID,
		"reason":       "losing branch",
		"keep_partial": true,
	})
	if pruneRes.IsError {
		t.Fatalf("prune failed: %+v", pruneRes)
	}
	prunedSnap := pruneRes.StructuredContent.(*swarm.SwarmSnapshot)
	if prunedSnap.Status != swarm.SwarmStatusPruned || prunedSnap.PruneReason != "losing branch" {
		t.Fatalf("unexpected pruned snapshot: %+v", prunedSnap)
	}

	// Finish root swarm without force rejects while non-terminal tasks remain (swarm stays active).
	finReject := call(rootCoord, "nex_worker_manage", map[string]any{
		"action":       "finish",
		"swarm_id":     rootID,
		"status":       "completed",
		"kill_members": true,
		"cascade":      true,
	})
	if !finReject.IsError || !strings.Contains(finReject.Content[0].Text, "non-terminal task(s) remain") {
		t.Fatalf("expected finish without force to reject while non-terminal tasks remain, got: %+v", finReject)
	}
	if rootSnap, ok := mgr.GetSwarm(rootID); !ok || rootSnap.Status != swarm.SwarmStatusActive {
		t.Fatalf("expected root swarm to remain active after rejected finish, got ok=%v snap=%+v", ok, rootSnap)
	}

	// Finish root swarm with cascade=true, kill_members=true, force=true succeeds.
	finRes := call(rootCoord, "nex_worker_manage", map[string]any{
		"action":       "finish",
		"swarm_id":     rootID,
		"status":       "completed",
		"kill_members": true,
		"cascade":      true,
		"force":        true,
	})
	if finRes.IsError {
		t.Fatalf("root finish failed: %+v", finRes)
	}
}

func TestBlackboardAndAccordPromoteMCPTools(t *testing.T) {
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	token := "bb-accord-token"
	exec := &Executor{Swarms: mgr, Token: token}
	call := newSignedHelper(t, exec, token)

	coordConv := "conv-bb-coord"
	initRoot := call(coordConv, "nex_swarm_init", map[string]any{
		"title":        "Blackboard & Promote Swarm",
		"goal_purpose": "Verify nex_blackboard_put, nex_blackboard_query, and nex_accord_promote",
	})
	if initRoot.IsError {
		t.Fatalf("init failed: %+v", initRoot)
	}
	rootID := initRoot.StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	if res := call(coordConv, "nex_worker_spawn", map[string]any{
		"members": []map[string]any{
			{"name": "v-sec", "role": "verifier", "brief": "Security reviewer"},
			{"name": "v-arch", "role": "verifier", "brief": "Architecture reviewer"},
			{"name": "w-impl", "role": "worker", "brief": "Implementation worker"},
		},
	}); res.IsError {
		t.Fatalf("spawn failed: %+v", res)
	}
	snap, _ := mgr.GetSwarm(rootID)
	vSecConv := snap.Members["v-sec"].ConversationID
	vArchConv := snap.Members["v-arch"].ConversationID
	wImplConv := snap.Members["w-impl"].ConversationID

	// 1. Put root contract + hazard entries onto Blackboard.
	put1 := call(coordConv, "nex_blackboard_put", map[string]any{
		"id":             "bb_contract_1",
		"kind":           "contract",
		"domain":         "auth",
		"title":          "Require Ed25519 signature",
		"body":           "All grants must be signed",
		"files":          []string{"internal/auth/grant.go"},
		"status":         "confirmed",
		"notify_channel": "contracts",
	})
	if put1.IsError {
		t.Fatalf("nex_blackboard_put root contract failed: %+v", put1)
	}

	// Create and claim parent task so w-impl can sprout child swarm and promote a blackboard entry.
	if res := call(coordConv, "nex_task_create", map[string]any{
		"name":        "t_auth",
		"purpose":     "Auth subtask",
		"owned_paths": []string{"internal/auth/**"},
		"witnesses":   []string{"v-sec"},
	}); res.IsError {
		t.Fatalf("create t_auth failed: %+v", res)
	}
	if res := call(wImplConv, "nex_task_claim", map[string]any{"task_name": "t_auth"}); res.IsError {
		t.Fatalf("claim t_auth failed: %+v", res)
	}
	childRes := call(wImplConv, "nex_swarm_init", map[string]any{
		"title":            "Auth Child",
		"goal_purpose":     "Investigate auth",
		"parent_swarm_id":  rootID,
		"parent_task_name": "t_auth",
	})
	if childRes.IsError {
		t.Fatalf("child init failed: %+v", childRes)
	}
	childID := childRes.StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	// Child puts local finding + promotes a hazard to parent.
	putChild := call(wImplConv, "nex_blackboard_put", map[string]any{
		"swarm_id":          childID,
		"id":                "bb_child_hazard",
		"kind":              "hazard",
		"domain":            "auth",
		"title":             "Nonce replay risk",
		"body":              "Check nonce uniqueness",
		"files":             []string{"internal/auth/nonce.go"},
		"promote_to_parent": true,
	})
	if putChild.IsError {
		t.Fatalf("child nex_blackboard_put(promote_to_parent=true) failed: %+v", putChild)
	}

	// Query from child with include_ancestors default (true at depth > 0) filtering by file prefix!
	qChild := call(wImplConv, "nex_blackboard_query", map[string]any{
		"swarm_id": childID,
		"file":     "internal/auth/",
	})
	if qChild.IsError {
		t.Fatalf("nex_blackboard_query(child) failed: %+v", qChild)
	}
	qcMap := qChild.StructuredContent.(map[string]any)
	qcEntries := qcMap["entries"].([]swarm.BlackboardEntry)
	if len(qcEntries) < 2 {
		t.Fatalf("expected ancestor contract + child hazard (>=2 entries), got %d: %+v", len(qcEntries), qcEntries)
	}

	// Query root directly for domain="auth", kind="hazard" -> sees promoted hazard!
	qRootHazard := call(coordConv, "nex_blackboard_query", map[string]any{
		"swarm_id": rootID,
		"kind":     "hazard",
		"domain":   "auth",
	})
	if qRootHazard.IsError || qRootHazard.StructuredContent.(map[string]any)["count"] != 1 {
		t.Fatalf("expected 1 promoted hazard in root blackboard, got: %+v", qRootHazard)
	}

	// Finish child swarm cleanly before Accord tests.
	if res := call(coordConv, "nex_worker_manage", map[string]any{"action": "finish", "swarm_id": childID}); res.IsError {
		t.Fatalf("finish child failed: %+v", res)
	}

	// 2. Stage-1 public brainstorm Accord using subcommittee_members + domain.
	openStage1 := call(coordConv, "nex_accord_open", map[string]any{
		"swarm_id":             rootID,
		"gate_id":              "brainstorm_auth",
		"purpose":              "Brainstorm auth design options",
		"domain":               "auth",
		"privacy":              "public",
		"allow_proposals":      true,
		"subcommittee_members": []string{"v-sec", "v-arch"},
		"auto_resolve":         true,
		"options": []map[string]any{
			{"id": "opt_ed25519", "title": "Ed25519 grants"},
			{"id": "opt_hmac", "title": "HMAC grants"},
		},
	})
	if openStage1.IsError {
		t.Fatalf("open Stage-1 accord failed: %+v", openStage1)
	}
	if res := call(vSecConv, "nex_accord_vote", map[string]any{
		"swarm_id":  rootID,
		"gate_id":   "brainstorm_auth",
		"option_id": "opt_ed25519",
		"rationale": "Prefer Ed25519 asymmetric verification",
	}); res.IsError {
		t.Fatalf("v-sec stage-1 vote failed: %+v", res)
	}
	if res := call(vArchConv, "nex_accord_vote", map[string]any{
		"swarm_id":  rootID,
		"gate_id":   "brainstorm_auth",
		"option_id": "opt_ed25519",
		"rationale": "Agree on Ed25519",
	}); res.IsError {
		t.Fatalf("v-arch stage-1 vote failed: %+v", res)
	}

	// 3. Promote Stage-1 -> Stage-2 sealed_paillier Accord via nex_accord_promote!
	promoteRes := call(coordConv, "nex_accord_promote", map[string]any{
		"swarm_id":                 rootID,
		"source_gate_id":           "brainstorm_auth",
		"target_gate_id":           "ratify_auth",
		"title":                    "Ratify final auth mechanism",
		"top_k":                    2,
		"derive_from_tasks":        []string{"t_auth"},
		"voters":                   []string{"v-arch"},
		"allow_veto":               true,
		"reveal_rationale_authors": false,
	})
	if promoteRes.IsError {
		t.Fatalf("nex_accord_promote failed: %+v", promoteRes)
	}
	stage2 := promoteRes.StructuredContent.(*swarm.AccordRecord)
	if stage2.Privacy != nex.BallotPrivacySealedPaillier || stage2.PolicyHash == "" || stage2.PromotedFromGateID != "brainstorm_auth" {
		t.Fatalf("unexpected promoted Stage-2 accord: %+v", stage2)
	}

	// Vote on Stage-2 with separate veto_reason vs sealed rationale.
	if res := call(vSecConv, "nex_accord_vote", map[string]any{
		"swarm_id":  rootID,
		"gate_id":   "ratify_auth",
		"option_id": "opt_ed25519",
		"rationale": "Private sealed ballot reasoning",
	}); res.IsError {
		t.Fatalf("v-sec stage-2 vote failed: %+v", res)
	}
	if res := call(vArchConv, "nex_accord_vote", map[string]any{
		"swarm_id":  rootID,
		"gate_id":   "ratify_auth",
		"option_id": "opt_ed25519",
		"rationale": "Arch sealed rationale",
	}); res.IsError {
		t.Fatalf("v-arch stage-2 vote failed: %+v", res)
	}
	finalVote := call(wImplConv, "nex_accord_vote", map[string]any{
		"swarm_id":    rootID,
		"gate_id":     "ratify_auth",
		"option_id":   "opt_ed25519",
		"veto_reason": "Separate explicit veto text",
		"rationale":   "Impl sealed rationale",
	})
	if finalVote.IsError {
		t.Fatalf("w-impl stage-2 vote failed: %+v", finalVote)
	}
	ratified := finalVote.StructuredContent.(*swarm.AccordRecord)
	if ratified.Phase != nex.AccordPhaseDecided || len(ratified.ReleasedRationales) != 3 {
		t.Fatalf("expected Stage-2 decided with 3 released rationales, got phase=%s rationales=%d", ratified.Phase, len(ratified.ReleasedRationales))
	}
}

func initTestGitRepoMCP(t *testing.T) string {
	t.Helper()
	repoDir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", repoDir}, args...)...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	run("init", "-b", "main")
	run("config", "user.email", "test@example.com")
	run("config", "user.name", "Test")
	if err := os.WriteFile(filepath.Join(repoDir, "file_a.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "file_b.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "file_a.go", "file_b.go")
	run("commit", "-m", "init")
	return repoDir
}

func TestNexWorkspace_SchemaUnverifiedSwarmAndSoloFlows(t *testing.T) {
	// 1. Verify nex_workspace schema, action enum, and additive params on existing tools.
	defs := ToolDefinitions()
	if len(defs) != 27 {
		t.Fatalf("expected 27 tools, got %d", len(defs))
	}
	byName := make(map[string]ToolDef, len(defs))
	for _, d := range defs {
		byName[d.Name] = d
	}
	wsDef, ok := byName["nex_workspace"]
	if !ok {
		t.Fatal("nex_workspace missing from ToolDefinitions()")
	}
	wsProps := wsDef.InputSchema["properties"].(map[string]any)
	actionProp := wsProps["action"].(map[string]any)
	enumVals, ok := actionProp["enum"].([]string)
	if !ok || len(enumVals) != 8 {
		t.Fatalf("expected 8-action enum on nex_workspace.action, got %+v", actionProp["enum"])
	}
	for _, key := range []string{
		"action", "workspace_uris", "ws_key", "label", "goal", "paths", "ttl_seconds",
		"kind", "title", "body", "status", "supersedes_id", "id",
		"to", "to_member", "text", "intent", "thread_id", "ttl_hops", "silent", "wake",
		"artifact_ref", "branch", "commit_sha",
		"since_seq", "unread_only", "path", "from", "limit", "include_dirty",
	} {
		if _, exists := wsProps[key]; !exists {
			t.Fatalf("nex_workspace missing property %q", key)
		}
	}
	for tool, prop := range map[string]string{
		"nex_blackboard_query": "include_workspace_peers",
		"nex_worker_spawn":     "scoped_paths",
		"nex_worker_manage":    "allow_disjoint_dirty",
	} {
		props := byName[tool].InputSchema["properties"].(map[string]any)
		if _, exists := props[prop]; !exists {
			t.Fatalf("%s missing additive property %q", tool, prop)
		}
	}

	// 2. Setup Manager + Executor with HMAC verification enabled.
	repoDir := initTestGitRepoMCP(t)
	wsURI := "file://" + repoDir
	pluginDir := t.TempDir()
	mgr, err := swarm.NewManager(nil, pluginDir, pluginDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	token := "ws-mcp-token"
	exec := &Executor{Swarms: mgr, Token: token}
	call := newSignedHelper(t, exec, token)

	// 3. Unverified caller: status succeeds, mutating/cursor-advancing actions fail closed.
	unverifiedStatus := exec.Execute(context.Background(), "nex_workspace", map[string]any{
		"action":         "status",
		"workspace_uris": []string{wsURI},
	})
	if unverifiedStatus.IsError {
		t.Fatalf("expected unverified nex_workspace(action=status) to succeed, got %+v", unverifiedStatus)
	}
	for _, act := range []string{"join", "claim", "release", "note", "message", "read", "leave"} {
		res := exec.Execute(context.Background(), "nex_workspace", map[string]any{
			"action":         act,
			"workspace_uris": []string{wsURI},
		})
		if !res.IsError || !strings.Contains(res.Content[0].Text, "unverified caller identity") {
			t.Fatalf("expected unverified nex_workspace(action=%s) rejected, got %+v", act, res)
		}
	}

	// 4. Two root swarms sharing repoDir -> init & status surface Active Workspace Peers footer.
	coordA := "conv-ws-coord-a"
	initA := call(coordA, "nex_swarm_init", map[string]any{
		"title":          "Swarm Alpha",
		"goal_purpose":   "Refactor file_a",
		"workspace_uris": []string{wsURI},
	})
	if initA.IsError {
		t.Fatalf("initA failed: %+v", initA)
	}
	if strings.Contains(initA.Content[0].Text, "Active Workspace Peers") {
		t.Fatalf("did not expect Active Workspace Peers footer when no peers exist yet:\n%s", initA.Content[0].Text)
	}
	swarmA := initA.StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	if res := call(coordA, "nex_task_create", map[string]any{
		"swarm_id":    swarmA,
		"name":        "t_alpha",
		"purpose":     "Work on file_a",
		"owned_paths": []string{"file_a.go"},
	}); res.IsError {
		t.Fatalf("create t_alpha failed: %+v", res)
	}
	if res := call(coordA, "nex_worker_spawn", map[string]any{
		"swarm_id":  swarmA,
		"name":      "w-a",
		"brief":     "Alpha worker",
		"task_name": "t_alpha",
	}); res.IsError {
		t.Fatalf("spawn w-a failed: %+v", res)
	}

	coordB := "conv-ws-coord-b"
	initB := call(coordB, "nex_swarm_init", map[string]any{
		"title":          "Swarm Beta",
		"goal_purpose":   "Implement file_b",
		"workspace_uris": []string{wsURI},
	})
	if initB.IsError {
		t.Fatalf("initB failed: %+v", initB)
	}
	if !strings.Contains(initB.Content[0].Text, "Active Workspace Peers") || !strings.Contains(initB.Content[0].Text, swarmA) {
		t.Fatalf("expected initB output to include Active Workspace Peers naming %s:\n%s", swarmA, initB.Content[0].Text)
	}
	swarmB := initB.StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	statusA := call(coordA, "nex_swarm_status", map[string]any{"swarm_id": swarmA})
	if statusA.IsError || !strings.Contains(statusA.Content[0].Text, "Active Workspace Peers") || !strings.Contains(statusA.Content[0].Text, swarmB) {
		t.Fatalf("expected statusA output to include Active Workspace Peers naming %s:\n%+v", swarmB, statusA)
	}

	// 5. Security: non-member / sibling swarm cannot spoof swarm_id on message/note/read.
	spoofMsg := call(coordB, "nex_workspace", map[string]any{
		"action":         "message",
		"swarm_id":       swarmA,
		"workspace_uris": []string{wsURI},
		"to":             swarmB,
		"text":           "spoofed from A",
	})
	if !spoofMsg.IsError || !strings.Contains(spoofMsg.Content[0].Text, "not authorized") {
		t.Fatalf("expected non-member swarm_id spoof on message rejected, got %+v", spoofMsg)
	}
	spoofRead := call(coordB, "nex_workspace", map[string]any{
		"action":         "read",
		"swarm_id":       swarmA,
		"workspace_uris": []string{wsURI},
	})
	if !spoofRead.IsError || !strings.Contains(spoofRead.Content[0].Text, "not authorized") {
		t.Fatalf("expected non-member swarm_id spoof on read rejected, got %+v", spoofRead)
	}

	// 6. Two-root-swarm status -> message -> read + blackboard include_workspace_peers.
	wsStatus := call(coordB, "nex_workspace", map[string]any{
		"action":         "status",
		"workspace_uris": []string{wsURI},
	})
	if wsStatus.IsError {
		t.Fatalf("wsStatus failed: %+v", wsStatus)
	}
	rep := wsStatus.StructuredContent.(*swarm.WorkspaceStatusReport)
	if len(rep.Swarms) != 2 {
		t.Fatalf("expected 2 swarms in workspace status, got %d", len(rep.Swarms))
	}

	msgRes := call(coordB, "nex_workspace", map[string]any{
		"action":         "message",
		"workspace_uris": []string{wsURI},
		"to":             swarmA,
		"intent":         "request_reply",
		"paths":          []string{"file_a.go"},
		"text":           "Need read access to file_a.go",
	})
	if msgRes.IsError {
		t.Fatalf("ws message failed: %+v", msgRes)
	}
	evMsg := msgRes.StructuredContent.(*swarm.WorkspaceEvent)
	if evMsg.FromSession != swarmB || evMsg.ToSession != swarmA {
		t.Fatalf("unexpected workspace message sender/target: %+v", evMsg)
	}

	// Swarm A reads workspace bus with unread_only=true and advances Swarm A's cursor.
	readA := call(coordA, "nex_workspace", map[string]any{
		"action":         "read",
		"workspace_uris": []string{wsURI},
		"unread_only":    true,
	})
	if readA.IsError {
		t.Fatalf("ws readA failed: %+v", readA)
	}
	readResA := readA.StructuredContent.(*swarm.WorkspaceReadResult)
	if !readResA.CursorAdvanced || len(readResA.Events) != 1 || readResA.Events[0].Body != "Need read access to file_a.go" {
		t.Fatalf("unexpected ws readA result: %+v", readResA)
	}

	// 7. Solo conversation flow: join (with _caller_root_conv_id stripped) -> claim -> note -> release -> leave.
	soloConv := "conv-solo-ws-1"
	joinRes := call(soloConv, "nex_workspace", map[string]any{
		"action":                       "join",
		"workspace_uris":               []string{wsURI},
		activeconv.CallerRootConvField: "conv-solo-root-1",
		"label":                        "solo-helper",
		"goal":                         "Fix docs",
	})
	if joinRes.IsError {
		t.Fatalf("solo join failed: %+v", joinRes)
	}
	soloSess := joinRes.StructuredContent.(*swarm.WorkspaceSoloSession)
	if soloSess.RootConvID != "conv-solo-root-1" || soloSess.Label != "solo-helper" {
		t.Fatalf("unexpected solo session after join: %+v", soloSess)
	}

	claimRes := call(soloConv, "nex_workspace", map[string]any{
		"action":         "claim",
		"workspace_uris": []string{wsURI},
		"paths":          []string{"docs/notes.md"},
		"ttl_seconds":    300,
	})
	if claimRes.IsError {
		t.Fatalf("solo claim failed: %+v", claimRes)
	}
	claimedSess := claimRes.StructuredContent.(*swarm.WorkspaceSoloSession)
	if _, ok := claimedSess.SoftClaims["docs/notes.md"]; !ok {
		t.Fatalf("expected docs/notes.md soft claim, got %+v", claimedSess.SoftClaims)
	}

	noteRes := call(soloConv, "nex_workspace", map[string]any{
		"action":         "note",
		"workspace_uris": []string{wsURI},
		"kind":           "contract",
		"title":          "Shared API schema",
		"body":           "Keep JSON field names snake_case",
		"paths":          []string{"docs/notes.md"},
	})
	if noteRes.IsError {
		t.Fatalf("solo note failed: %+v", noteRes)
	}

	// Swarm A queries blackboard with include_workspace_peers=true -> sees solo's workspace note!
	bbPeerRes := call(coordA, "nex_blackboard_query", map[string]any{
		"swarm_id":                swarmA,
		"include_workspace_peers": true,
	})
	if bbPeerRes.IsError {
		t.Fatalf("nex_blackboard_query(include_workspace_peers=true) failed: %+v", bbPeerRes)
	}
	bbEntries := bbPeerRes.StructuredContent.(map[string]any)["entries"].([]swarm.BlackboardEntry)
	sawSharedNote := false
	for _, en := range bbEntries {
		if en.Title == "Shared API schema" {
			sawSharedNote = true
			break
		}
	}
	if !sawSharedNote {
		t.Fatalf("expected include_workspace_peers=true to include workspace note, got %+v", bbEntries)
	}

	relRes := call(soloConv, "nex_workspace", map[string]any{
		"action":         "release",
		"workspace_uris": []string{wsURI},
		"paths":          []string{"docs/notes.md"},
	})
	if relRes.IsError || len(relRes.StructuredContent.(*swarm.WorkspaceSoloSession).SoftClaims) != 0 {
		t.Fatalf("solo release failed: %+v", relRes)
	}

	leaveRes := call(soloConv, "nex_workspace", map[string]any{
		"action":         "leave",
		"workspace_uris": []string{wsURI},
	})
	if leaveRes.IsError {
		t.Fatalf("solo leave failed: %+v", leaveRes)
	}
}

func TestWorkerSpawnScopedAndMergeChildDisjointDirtyMCP(t *testing.T) {
	repoDir := initTestGitRepoMCP(t)
	wsURI := "file://" + repoDir
	pluginDir := t.TempDir()
	mgr, err := swarm.NewManager(nil, pluginDir, pluginDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Leave peer-dirty change on file_a.go and caller-scoped dirty change on file_b.go.
	if err := os.WriteFile(filepath.Join(repoDir, "file_a.go"), []byte("package main\n// peer edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "file_b.go"), []byte("package main\n// scoped dirty edit\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	mcpExec := &Executor{Swarms: mgr, AllowUnverified: true}
	coordConv := "conv-scoped-coord"
	initRes := mcpExec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"caller_conv_id": coordConv,
		"title":          "Scoped Worktree Swarm",
		"goal_purpose":   "Verify scoped_paths + include_dirty_paths + merge_child allow_disjoint_dirty",
		"workspace_uris": []string{wsURI},
	})
	if initRes.IsError {
		t.Fatalf("init failed: %+v", initRes)
	}
	swarmID := initRes.StructuredContent.(*swarm.SwarmSnapshot).SwarmID

	spawnRes := mcpExec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id":      coordConv,
		"swarm_id":            swarmID,
		"name":                "w-wt",
		"workspace":           "worktree",
		"brief":               "Edit file_b in isolated worktree",
		"scoped_paths":        []string{"file_b.go"},
		"include_dirty_paths": true,
	})
	if spawnRes.IsError {
		t.Fatalf("scoped worktree spawn failed: %+v", spawnRes)
	}
	mem := spawnRes.StructuredContent.(*swarm.MemberRecord)
	if mem.Worktree == nil {
		t.Fatal("expected worktree info on spawned member")
	}
	wtData, err := os.ReadFile(filepath.Join(mem.Worktree.Path, "file_b.go"))
	if err != nil || !strings.Contains(string(wtData), "scoped dirty edit") {
		t.Fatalf("expected worktree file_b.go to carry scoped dirty edit, got %q (err=%v)", string(wtData), err)
	}

	// Commit a new disjoint file in the worker worktree, then test merge_child with allow_disjoint_dirty=false vs true.
	if err := os.WriteFile(filepath.Join(mem.Worktree.Path, "file_c.go"), []byte("package main\n// from worktree\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"-C", mem.Worktree.Path, "config", "user.email", "test@example.com"},
		{"-C", mem.Worktree.Path, "config", "user.name", "Test"},
		{"-C", mem.Worktree.Path, "add", "file_c.go"},
		{"-C", mem.Worktree.Path, "commit", "-m", "add file_c"},
	} {
		if out, cErr := exec.Command("git", args...).CombinedOutput(); cErr != nil {
			t.Fatalf("git %v failed: %v\n%s", args, cErr, string(out))
		}
	}

	// Explicit allow_disjoint_dirty=false must fail because repoDir has dirty files.
	failMerge := mcpExec.Execute(context.Background(), "nex_worker_manage", map[string]any{
		"caller_conv_id":       coordConv,
		"swarm_id":             swarmID,
		"action":               "merge_child",
		"name":                 "w-wt",
		"allow_disjoint_dirty": false,
	})
	if !failMerge.IsError {
		t.Fatalf("expected merge_child with allow_disjoint_dirty=false to fail on dirty base, got %+v", failMerge)
	}

	// Default (allow_disjoint_dirty=true) merges file_c.go while preserving peer dirty file_a.go.
	okMerge := mcpExec.Execute(context.Background(), "nex_worker_manage", map[string]any{
		"caller_conv_id": coordConv,
		"swarm_id":       swarmID,
		"action":         "merge_child",
		"name":           "w-wt",
	})
	if okMerge.IsError {
		t.Fatalf("expected default merge_child (allow_disjoint_dirty=true) to succeed, got %+v", okMerge)
	}
	if _, err := os.Stat(filepath.Join(repoDir, "file_c.go")); err != nil {
		t.Fatalf("expected file_c.go merged into repoDir: %v", err)
	}
	peerData, err := os.ReadFile(filepath.Join(repoDir, "file_a.go"))
	if err != nil || !strings.Contains(string(peerData), "peer edit") {
		t.Fatalf("expected peer dirty file_a.go preserved, got %q (err=%v)", string(peerData), err)
	}

	// Homogeneous batch spawn (n=2) with scoped_paths + include_dirty_paths must route through
	// SpawnMembersMixed so both worktrees carry a fresh uncommitted scoped edit without peer dirty edits.
	if err := os.WriteFile(filepath.Join(repoDir, "file_b.go"), []byte("package main\n// batch scoped dirty marker\n"), 0o600); err != nil {
		t.Fatalf("write fresh scoped dirty edit to file_b.go: %v", err)
	}
	batchSpawn := mcpExec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id":      coordConv,
		"swarm_id":            swarmID,
		"name":                "w-batch",
		"n":                   2,
		"workspace":           "worktree",
		"brief":               "Batch scoped worktree edit",
		"scoped_paths":        []string{"file_b.go"},
		"include_dirty_paths": true,
	})
	if batchSpawn.IsError {
		t.Fatalf("batch scoped worktree spawn failed: %+v", batchSpawn)
	}
	batchSC := batchSpawn.StructuredContent.(map[string]any)
	batchMems := batchSC["members"].([]*swarm.MemberRecord)
	if len(batchMems) != 2 {
		t.Fatalf("expected 2 batch-spawned members, got %d", len(batchMems))
	}
	for _, bm := range batchMems {
		if bm.Worktree == nil {
			t.Fatalf("expected worktree info on batch member %q", bm.Name)
		}
		gotB, err := os.ReadFile(filepath.Join(bm.Worktree.Path, "file_b.go"))
		if err != nil || !strings.Contains(string(gotB), "batch scoped dirty marker") {
			t.Fatalf("batch member %q missing fresh scoped dirty marker in file_b.go: %q (err=%v)", bm.Name, string(gotB), err)
		}
		gotA, err := os.ReadFile(filepath.Join(bm.Worktree.Path, "file_a.go"))
		if err != nil || strings.Contains(string(gotA), "peer edit") {
			t.Fatalf("batch member %q leaked peer dirty edit in file_a.go: %q (err=%v)", bm.Name, string(gotA), err)
		}
	}
}

func TestFormatWorkspaceStatusUnattributedLabel(t *testing.T) {
	out := formatWorkspaceStatus(&swarm.WorkspaceStatusReport{
		WSKey: "/tmp/demo",
		DirtyFiles: []swarm.WorkspaceDirtyFile{
			{Path: "raw.txt", Owners: []string{"unattributed"}, Scope: "unattributed"},
			{Path: "engine.go", Owners: []string{"swm-1/@builder-1"}, Scope: "last_touched"},
		},
	})
	if strings.Contains(out, "unattributed (unattributed)") {
		t.Fatalf("unexpected duplicated unattributed label in:\n%s", out)
	}
	if !strings.Contains(out, "- `raw.txt` -> unattributed\n") {
		t.Fatalf("missing compact unattributed line in:\n%s", out)
	}
	if !strings.Contains(out, "- `engine.go` -> swm-1/@builder-1 (last_touched)\n") {
		t.Fatalf("missing last_touched line in:\n%s", out)
	}
}

func TestCL1_WorkerSpawnAutoTransportSchemaAndFallback(t *testing.T) {
	// 1. Verify ToolDefinitions() documents transport="auto" and comlink_peer="auto" on nex_worker_spawn.
	var spawnDef *ToolDef
	for i := range ToolDefinitions() {
		d := &ToolDefinitions()[i]
		if d.Name == "nex_worker_spawn" {
			spawnDef = d
			break
		}
	}
	if spawnDef == nil {
		t.Fatal("nex_worker_spawn missing from ToolDefinitions()")
	}
	props, _ := spawnDef.InputSchema["properties"].(map[string]any)
	trProp, _ := props["transport"].(map[string]any)
	cpProp, _ := props["comlink_peer"].(map[string]any)
	trDesc, _ := trProp["description"].(string)
	cpDesc, _ := cpProp["description"].(string)
	if !strings.Contains(trDesc, "auto") || !strings.Contains(cpDesc, "auto") {
		t.Fatalf("expected transport and comlink_peer schema descriptions to document 'auto', got transport=%q comlink_peer=%q", trDesc, cpDesc)
	}

	// 2. Execute nex_worker_spawn with transport="auto" & comlink_peer="auto" when 0 Comlink peers exist -> fail-closed local fallback.
	dir := t.TempDir()
	mgr, err := swarm.NewManager(nil, dir, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	exec := &Executor{Swarms: mgr, AllowUnverified: true}

	coordConv := "conv-mcp-cl1"
	initRes := exec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"caller_conv_id": coordConv,
		"title":          "MCP CL1 Auto",
		"goal_purpose":   "Verify transport=auto via MCP executor",
	})
	if initRes.IsError {
		t.Fatalf("nex_swarm_init failed: %+v", initRes)
	}

	autoRes := exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": coordConv,
		"name":           "w-mcp-auto",
		"role":           "worker",
		"transport":      "auto",
		"comlink_peer":   "auto",
		"brief":          "auto transport MCP check",
	})
	if autoRes.IsError {
		t.Fatalf("nex_worker_spawn(transport=auto) failed: %+v", autoRes)
	}
	mem, ok := autoRes.StructuredContent.(*swarm.MemberRecord)
	if !ok || mem.Transport != swarm.TransportLocal {
		t.Fatalf("expected fail-closed local fallback MemberRecord, got %+v", autoRes.StructuredContent)
	}

	// 3. Execute nex_worker_spawn with transport="comlink" & comlink_peer="auto" and 0 peers -> clear error.
	forcedRes := exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": coordConv,
		"name":           "w-mcp-comlink",
		"role":           "worker",
		"transport":      "comlink",
		"comlink_peer":   "auto",
		"brief":          "forced comlink with 0 peers",
	})
	if !forcedRes.IsError {
		t.Fatalf("expected forced transport=comlink with 0 peers to return IsError=true, got %+v", forcedRes)
	}
}

func TestAnnealingAndDepthDecayMCP_SchemaAndDispatch(t *testing.T) {
	// 1. Verify ToolDefinitions() exposes annealing_mode, auto_depth_decay, wtu_offload_ctx_tokens
	//    on nex_swarm_init and annealing_mode on nex_worker_spawn + members.items.
	defs := ToolDefinitions()
	byName := make(map[string]ToolDef, len(defs))
	for _, d := range defs {
		byName[d.Name] = d
	}
	initProps := byName["nex_swarm_init"].InputSchema["properties"].(map[string]any)
	for _, field := range []string{"annealing_mode", "auto_depth_decay", "wtu_offload_ctx_tokens"} {
		if _, ok := initProps[field]; !ok {
			t.Fatalf("nex_swarm_init schema missing %q", field)
		}
	}
	spawnProps := byName["nex_worker_spawn"].InputSchema["properties"].(map[string]any)
	if _, ok := spawnProps["annealing_mode"]; !ok {
		t.Fatal("nex_worker_spawn schema missing annealing_mode")
	}
	membersProp := spawnProps["members"].(map[string]any)
	memberItems := membersProp["items"].(map[string]any)
	memberProps := memberItems["properties"].(map[string]any)
	if _, ok := memberProps["annealing_mode"]; !ok {
		t.Fatal("nex_worker_spawn.members.items schema missing annealing_mode")
	}

	// 2. Verify default annealing_mode="balanced" + auto_depth_decay=true on auto_settle=true,
	//    explicit overrides, and annealing_mode propagation across single, members[], pools[], and scoped batch.
	repoDir := initTestGitRepoMCP(t)
	wsURI := "file://" + repoDir
	pluginDir := t.TempDir()
	mgr, err := swarm.NewManager(nil, pluginDir, pluginDir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()
	exec := &Executor{Swarms: mgr, AllowUnverified: true}

	defCoord := "conv-anneal-default"
	defRes := exec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"caller_conv_id": defCoord,
		"title":          "Default Annealing Swarm",
		"goal_purpose":   "Verify balanced annealing defaults",
		"auto_settle":    true,
	})
	if defRes.IsError {
		t.Fatalf("default nex_swarm_init failed: %+v", defRes)
	}
	defSnap := defRes.StructuredContent.(*swarm.SwarmSnapshot)
	if defSnap.AnnealingMode != swarm.AnnealingModeBalanced || !defSnap.AutoDepthDecay || defSnap.WTUOffloadCtxTokens != swarm.DefaultWTUOffloadCtxTokens {
		t.Fatalf("unexpected default annealing snapshot: mode=%q depth=%t wtu_ctx=%d", defSnap.AnnealingMode, defSnap.AutoDepthDecay, defSnap.WTUOffloadCtxTokens)
	}
	if !strings.Contains(defRes.Content[0].Text, "mode=`balanced`") || !strings.Contains(defRes.Content[0].Text, "auto_depth_decay=`true`") {
		t.Fatalf("expected annealing summary in init text, got:\n%s", defRes.Content[0].Text)
	}

	ovCoord := "conv-anneal-override"
	ovRes := exec.Execute(context.Background(), "nex_swarm_init", map[string]any{
		"caller_conv_id":         ovCoord,
		"title":                  "Aggressive Annealing Swarm",
		"goal_purpose":           "Verify explicit annealing overrides and spawn propagation",
		"auto_settle":            true,
		"annealing_mode":         "aggressive",
		"auto_depth_decay":       false,
		"wtu_offload_ctx_tokens": 48000,
		"workspace_uris":         []string{wsURI},
	})
	if ovRes.IsError {
		t.Fatalf("override nex_swarm_init failed: %+v", ovRes)
	}
	ovSnap := ovRes.StructuredContent.(*swarm.SwarmSnapshot)
	if ovSnap.AnnealingMode != swarm.AnnealingModeAggressive || ovSnap.AutoDepthDecay || ovSnap.WTUOffloadCtxTokens != 48000 {
		t.Fatalf("unexpected override annealing snapshot: mode=%q depth=%t wtu_ctx=%d", ovSnap.AnnealingMode, ovSnap.AutoDepthDecay, ovSnap.WTUOffloadCtxTokens)
	}

	// Single spawn with explicit annealing_mode.
	singleRes := exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": ovCoord,
		"swarm_id":       ovSnap.SwarmID,
		"name":           "w-single-off",
		"annealing_mode": "off",
		"brief":          "Single spawn annealing off",
	})
	if singleRes.IsError {
		t.Fatalf("single spawn failed: %+v", singleRes)
	}
	if got := singleRes.StructuredContent.(*swarm.MemberRecord).AnnealingMode; got != swarm.AnnealingModeOff {
		t.Fatalf("single spawn AnnealingMode = %q, want off", got)
	}

	// members[] spawn with per-member + top-level fallback annealing_mode.
	mixRes := exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": ovCoord,
		"swarm_id":       ovSnap.SwarmID,
		"annealing_mode": "balanced",
		"members": []map[string]any{
			{"name": "w-mix-inherit", "brief": "Inherits top-level balanced"},
			{"name": "w-mix-off", "annealing_mode": "off", "brief": "Explicit off"},
		},
	})
	if mixRes.IsError {
		t.Fatalf("members[] spawn failed: %+v", mixRes)
	}
	mixMems := mixRes.StructuredContent.(map[string]any)["members"].([]*swarm.MemberRecord)
	if mixMems[0].AnnealingMode != swarm.AnnealingModeBalanced || mixMems[1].AnnealingMode != swarm.AnnealingModeOff {
		t.Fatalf("members[] AnnealingMode mismatch: got %q, %q", mixMems[0].AnnealingMode, mixMems[1].AnnealingMode)
	}

	// pools[] spawn with per-pool + top-level fallback annealing_mode.
	poolRes := exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": ovCoord,
		"swarm_id":       ovSnap.SwarmID,
		"annealing_mode": "balanced",
		"pools": []map[string]any{
			{"name": "p-agg", "annealing_mode": "aggressive", "n": 1, "brief": "Pool explicit aggressive"},
			{"name": "p-top", "n": 1, "brief": "Pool fallback balanced"},
		},
	})
	if poolRes.IsError {
		t.Fatalf("pools[] spawn failed: %+v", poolRes)
	}
	poolMems := poolRes.StructuredContent.(map[string]any)["members"].([]*swarm.MemberRecord)
	if poolMems[0].AnnealingMode != swarm.AnnealingModeAggressive || poolMems[1].AnnealingMode != swarm.AnnealingModeBalanced {
		t.Fatalf("pools[] AnnealingMode mismatch: got %q, %q", poolMems[0].AnnealingMode, poolMems[1].AnnealingMode)
	}

	// Scoped batch spawn (n=2 + scoped_paths) propagates annealing_mode.
	batchRes := exec.Execute(context.Background(), "nex_worker_spawn", map[string]any{
		"caller_conv_id": ovCoord,
		"swarm_id":       ovSnap.SwarmID,
		"name":           "w-scoped",
		"n":              2,
		"workspace":      "worktree",
		"scoped_paths":   []string{"README.md"},
		"annealing_mode": "off",
		"brief":          "Scoped batch annealing off",
	})
	if batchRes.IsError {
		t.Fatalf("scoped batch spawn failed: %+v", batchRes)
	}
	batchMems := batchRes.StructuredContent.(map[string]any)["members"].([]*swarm.MemberRecord)
	for _, bm := range batchMems {
		if bm.AnnealingMode != swarm.AnnealingModeOff {
			t.Fatalf("scoped batch member %s AnnealingMode = %q, want off", bm.Name, bm.AnnealingMode)
		}
	}
}
