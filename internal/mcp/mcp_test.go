package mcp

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v2/nex"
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
	if len(defs) != 18 {
		t.Fatalf("expected 18 MCP tool definitions, got %d", len(defs))
	}
	foundAttest := false
	for _, d := range defs {
		if d.Name == "nex_accord_attest" {
			foundAttest = true
			break
		}
	}
	if !foundAttest {
		t.Fatal("expected nex_accord_attest in ToolDefinitions")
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

	// Finish with kill_members=true kills remaining ver-1 and closes swarm.
	finRes := call(coordConv, "nex_worker_manage", map[string]any{
		"action":       "finish",
		"status":       "completed",
		"kill_members": true,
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
			{"name": "vg", "role": "verifier", "model": "hydrogen-high", "count": 2, "start_parked": true, "brief": "Google reviewer"},
			{"name": "hm", "role": "worker", "model": "hydrogen-medium", "n": 2, "start_parked": true, "brief": "Standard workers"},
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
			{Label: "Gemini Flash Lite (Highest)", ModelEnum: "MODEL_TEST_FLASH_LITE", QuotaPct: 92, AliasHints: []string{"flash-lite"}},
			{Label: "Gemini 4 Hydrogen (Medium)", ModelEnum: "MODEL_TEST_HYDROGEN_MEDIUM", QuotaPct: 80, AliasHints: []string{"hydrogen-medium"}},
			{Label: "Gemini 4 Hydrogen (High)", ModelEnum: "MODEL_TEST_HYDROGEN_HIGH", QuotaPct: 75, AliasHints: []string{"hydrogen-high"}},
			{Label: "Gemini 4 Neon (XHigh)", ModelEnum: "MODEL_TEST_NEON_XHIGH", QuotaPct: 70, AliasHints: []string{"neon-xhigh"}},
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

	// 1. action=models emits ModelRoleTag annotations across the public model ladder.
	modelsRes := call(coordConv, "nex_worker_manage", map[string]any{
		"action": "models",
	})
	if modelsRes.IsError {
		t.Fatalf("action=models failed: %+v", modelsRes)
	}
	modelsTxt := modelsRes.Content[0].Text
	for _, want := range []string{
		"Live Antigravity models:",
		"[trivial · primary lite]",
		"[standard]",
		"[complex]",
		"[critical]",
	} {
		if !strings.Contains(modelsTxt, want) {
			t.Fatalf("action=models output missing %q:\n%s", want, modelsTxt)
		}
	}

	// 2. Batch nex_task_create emits advisory suggested_lite_tasks for untagged scout_* without mutating CostTier.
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
		if r.Name == "scout_repo" && r.CostTier != "" {
			t.Fatalf("expected scout_repo CostTier to remain unmutated empty string, got %q", r.CostTier)
		}
	}

	// 3. Single-task nex_task_create emits advisory without mutating CostTier or StructuredContent shape.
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
	if rec.CostTier != "" {
		t.Fatalf("expected single-task CostTier unmutated empty string, got %q", rec.CostTier)
	}
}
